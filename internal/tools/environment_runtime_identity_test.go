package tools

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
	"golang.org/x/sys/unix"
)

func TestWorkspaceRuntimeCopiesPreserveBuildContract(t *testing.T) {
	const contract = "2928ffd67d192eb2eb787cd9dd3155953091def11d17e6e120617a7e8460570c"
	if got := WorkspaceBuildContract(); got != contract {
		t.Fatalf("workspace build contract changed: %s", got)
	}
}

type runtimeTarFile struct {
	tar.Header
	body string
}

func runtimeTarFixture() []runtimeTarFile {
	return []runtimeTarFile{
		{Header: tar.Header{Name: "opt/pandbox/runtime/", Typeflag: tar.TypeDir, Mode: 0755}},
		{Header: tar.Header{Name: "opt/pandbox/runtime/program", Typeflag: tar.TypeReg, Mode: 0755}, body: "program"},
		{Header: tar.Header{Name: "etc/profile.d/pandbox-tools.sh", Typeflag: tar.TypeReg, Mode: 0444}, body: "profile"},
		{Header: tar.Header{Name: "etc/claude-code/", Typeflag: tar.TypeDir, Mode: 0755}},
		{Header: tar.Header{Name: "etc/claude-code/config", Typeflag: tar.TypeReg, Mode: 0644}, body: "config"},
	}
}

func encodeRuntimeTar(t *testing.T, files []runtimeTarFile) []byte {
	t.Helper()
	var data bytes.Buffer
	writer := tar.NewWriter(&data)
	for _, file := range files {
		file.Size = int64(len(file.body))
		if err := writer.WriteHeader(&file.Header); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Write([]byte(file.body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return data.Bytes()
}

const runtimeAliasTestPlatform = "linux/amd64"

type runtimeAliasFixture struct {
	builder                           BuildxBuilder
	dir, base, alias, ownerKey, other string
}

func newRuntimeAliasFixture(t *testing.T) runtimeAliasFixture {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("DOCKER_CONFIG", dir)
	t.Setenv("BUILDX_CONFIG", dir)
	t.Setenv("WORKSPACE_RUNTIME_ALIAS_TEST", dir)
	t.Setenv("WORKSPACE_RUNTIME_ALIAS_TEST_FAILURE", "")
	docker := filepath.Join(dir, "docker")
	const script = `#!/bin/sh
state=$WORKSPACE_RUNTIME_ALIAS_TEST
case "$1 $2" in
  'buildx inspect') echo 'Driver: docker' ;;
  'image inspect')
    if [ "$4" = '{{json .Config.Labels}}' ]; then cat "$state/labels"; else
      printf '{"Id":"%s","Os":"linux","Architecture":"amd64"}' "$5"
    fi ;;
  'image rm')
    test "$3" = --no-prune || exit 91
    printf 'rm %s\n' "$4" >> "$state/calls"
    if [ "$WORKSPACE_RUNTIME_ALIAS_TEST_FAILURE" = "$(grep -c '^rm ' "$state/calls")" ]; then
      echo 'private Docker error details' >&2
      exit 93
    fi
    test -e "$state/$4" || { echo 'No such image' >&2; exit 1; }
    rm -- "$state/$4" ;;
  'image tag')
    printf 'tag %s %s\n' "$3" "$4" >> "$state/calls"
    test ! -e "$state/$4" || exit 92
    touch "$state/$4" ;;
  'buildx build') cat "$state/runtime.tar" ;;
  *) exit 99 ;;
esac
`
	const owner = "test-installation"
	ownerKey := sha256Hex([]byte(owner + "\x00" + runtimeAliasTestPlatform))
	alias := "pandbox-runtime-base:owner-" + ownerKey
	other := "pandbox-runtime-base:owner-" + sha256Hex([]byte("another-installation\x00"+runtimeAliasTestPlatform))
	base := "sha256:" + strings.Repeat("a", 64)
	for name, data := range map[string][]byte{
		"docker":      []byte(script),
		"labels":      []byte(`{"io.pandbox.dependencies.base":"` + base + `","io.pandbox.runtime.protocol":"p","io.pandbox.runtime.contract":"c"}`),
		"runtime.tar": encodeRuntimeTar(t, runtimeTarFixture()),
		alias:         nil, // Left by a terminated probe of a different base.
		other:         nil,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0700); err != nil {
			t.Fatal(err)
		}
	}
	return runtimeAliasFixture{
		builder: BuildxBuilder{DockerBinary: docker, OwnerScope: owner},
		dir:     dir, base: base, alias: alias, ownerKey: ownerKey, other: other,
	}
}

func TestWorkspaceRuntimeProbeReclaimsItsPreviousAlias(t *testing.T) {
	fixture := newRuntimeAliasFixture(t)
	lock, err := os.OpenFile(filepath.Join(fixture.dir, "pandbox-runtime-"+fixture.ownerKey+".lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.builder.probeWorkspaceRuntime(t.Context(), runtimeAliasTestPlatform, fixture.base); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("probe entered another process's alias transaction: %v", err)
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	identity, err := fixture.builder.probeWorkspaceRuntime(t.Context(), runtimeAliasTestPlatform, fixture.base)
	if err != nil || identity == "" {
		t.Fatalf("probe after stale alias: identity=%q err=%v", identity, err)
	}
	calls, err := os.ReadFile(filepath.Join(fixture.dir, "calls"))
	want := "rm " + fixture.alias + "\ntag " + fixture.base + " " + fixture.alias + "\nrm " + fixture.alias + "\n"
	if err != nil || string(calls) != want {
		t.Fatalf("probe did not reclaim and release its exact alias: %q err=%v", calls, err)
	}
	if _, err := os.Stat(filepath.Join(fixture.dir, fixture.other)); err != nil {
		t.Fatalf("probe touched another owner's alias: %v", err)
	}
}

func TestWorkspaceRuntimeProbeStopsOnPreTagCleanupFailure(t *testing.T) {
	fixture := newRuntimeAliasFixture(t)
	t.Setenv("WORKSPACE_RUNTIME_ALIAS_TEST_FAILURE", "1")
	identity, err := fixture.builder.probeWorkspaceRuntime(t.Context(), runtimeAliasTestPlatform, fixture.base)
	var failure *ClassifiedError
	reason, permanent := workspaceRuntimeProbeFailure(err)
	if identity != "" || !errors.As(err, &failure) || failure.Class != FailureInfrastructure ||
		reason != "runtime_alias_cleanup_failed" || permanent {
		t.Fatalf("pre-tag removal did not return a transient cleanup failure: identity=%q reason=%s permanent=%t err=%v", identity, reason, permanent, err)
	}
	calls, err := os.ReadFile(filepath.Join(fixture.dir, "calls"))
	if err != nil || string(calls) != "rm "+fixture.alias+"\n" {
		t.Fatalf("probe continued after removal failed: %q err=%v", calls, err)
	}
}

func TestWorkspaceRuntimeProbeLogsSanitizedDeferredCleanupFailure(t *testing.T) {
	fixture := newRuntimeAliasFixture(t)
	t.Setenv("WORKSPACE_RUNTIME_ALIAS_TEST_FAILURE", "2")
	var log bytes.Buffer
	previousLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&log, nil)))
	t.Cleanup(func() { slog.SetDefault(previousLogger) })

	identity, err := fixture.builder.probeWorkspaceRuntime(t.Context(), runtimeAliasTestPlatform, fixture.base)
	if err != nil || identity == "" {
		t.Fatalf("deferred removal discarded a measured identity: identity=%q err=%v", identity, err)
	}
	var entry map[string]any
	if err := json.Unmarshal(log.Bytes(), &entry); err != nil {
		t.Fatalf("one cleanup log entry is required: %v (%q)", err, log.Bytes())
	}
	if entry["event"] != "workspace_runtime_alias_cleanup" || entry["reason_code"] != "runtime_alias_cleanup_failed" ||
		entry["failure_class"] != string(FailureInfrastructure) || bytes.Contains(log.Bytes(), []byte("private Docker error details")) {
		t.Fatalf("cleanup log did not provide the sanitized failure class: %s", log.Bytes())
	}
}

func TestWorkspaceRuntimeTarIdentity(t *testing.T) {
	files := append(runtimeTarFixture(),
		runtimeTarFile{Header: tar.Header{Name: "opt/pandbox/runtime/alias", Typeflag: tar.TypeLink, Linkname: "opt/pandbox/runtime/program"}},
		runtimeTarFile{Header: tar.Header{Name: "opt/pandbox/runtime/command", Typeflag: tar.TypeSymlink, Linkname: "program", Mode: 0777}},
	)
	files[1].PAXRecords = map[string]string{"SCHILY.xattr.user.sample": "\xff\x00"}
	metadata := workspaceBaseInputs{Prerequisite: "prerequisite", Protocol: "protocol", Contract: "contract"}
	sum := func(files []runtimeTarFile, platform string, metadata workspaceBaseInputs) string {
		t.Helper()
		result, err := hashWorkspaceRuntimeTar(bytes.NewReader(encodeRuntimeTar(t, files)), platform, metadata)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	original := sum(files, "linux/arm64", metadata)
	rewritten := slices.Clone(files)
	rewritten[5].Header, rewritten[1].Header = rewritten[1].Header, rewritten[5].Header
	rewritten[5].Name, rewritten[1].Name = "./opt/pandbox/runtime/alias", "./opt/pandbox/runtime/program"
	rewritten[5].body, rewritten[1].body = rewritten[1].body, ""
	rewritten[1].Linkname = "./opt/pandbox/runtime/alias"
	for i := range rewritten {
		rewritten[i].ModTime = time.Unix(12345+int64(i), 0)
	}
	slices.Reverse(rewritten)
	if got := sum(rewritten, "linux/arm64", metadata); got != original {
		t.Fatalf("mtime, tar order or hard-link representation changed identity: %s != %s", got, original)
	}
	for _, change := range []struct {
		name string
		edit func([]runtimeTarFile)
	}{
		{"runtime content", func(f []runtimeTarFile) { f[1].body += "edit" }},
		{"profile script", func(f []runtimeTarFile) { f[2].body += "edit" }},
		{"managed settings", func(f []runtimeTarFile) { f[4].body += "edit" }},
		{"setuid", func(f []runtimeTarFile) { f[1].Mode |= 04000 }},
		{"uid", func(f []runtimeTarFile) { f[1].Uid = 1000 }},
		{"gid", func(f []runtimeTarFile) { f[1].Gid = 1000 }},
		{"binary xattr", func(f []runtimeTarFile) { f[1].PAXRecords = map[string]string{"SCHILY.xattr.user.sample": "\xfe\x00"} }},
		{"symlink target", func(f []runtimeTarFile) { f[6].Linkname = "alias" }},
		{"independent inode", func(f []runtimeTarFile) {
			f[5].Header, f[5].body = f[1].Header, f[1].body
			f[5].Name = "opt/pandbox/runtime/alias"
		}},
	} {
		t.Run(change.name, func(t *testing.T) {
			changed := slices.Clone(files)
			change.edit(changed)
			if sum(changed, "linux/arm64", metadata) == original {
				t.Fatal("runtime change kept its identity")
			}
		})
	}
	for _, changed := range []workspaceBaseInputs{
		{Prerequisite: "other", Protocol: metadata.Protocol, Contract: metadata.Contract},
		{Prerequisite: metadata.Prerequisite, Protocol: "other", Contract: metadata.Contract},
		{Prerequisite: metadata.Prerequisite, Protocol: metadata.Protocol, Contract: "other"},
	} {
		if sum(files, "linux/arm64", changed) == original {
			t.Fatalf("runtime metadata change ignored: %+v", changed)
		}
	}
	if sum(files, "linux/amd64", metadata) == original {
		t.Fatal("platform change ignored")
	}
}

func TestWorkspaceRuntimeTarRejectsIncompleteOrAmbiguousInputs(t *testing.T) {
	files := runtimeTarFixture()
	valid := encodeRuntimeTar(t, files)
	for name, data := range map[string][]byte{
		"no footer":      valid[:len(valid)-1024],
		"one end block":  valid[:len(valid)-512],
		"trailing data":  append(slices.Clone(valid), 'x'),
		"missing script": encodeRuntimeTar(t, slices.Delete(slices.Clone(files), 2, 3)),
		"duplicate":      encodeRuntimeTar(t, append(slices.Clone(files), files[2])),
		"traversal":      encodeRuntimeTar(t, append(slices.Clone(files), runtimeTarFile{Header: tar.Header{Name: "opt/pandbox/runtime/../external", Typeflag: tar.TypeDir}})),
		"cyclic link":    encodeRuntimeTar(t, append(slices.Clone(files), runtimeTarFile{Header: tar.Header{Name: "opt/pandbox/runtime/cycle", Typeflag: tar.TypeLink, Linkname: "opt/pandbox/runtime/cycle"}})),
	} {
		t.Run(name, func(t *testing.T) {
			if identity, err := hashWorkspaceRuntimeTar(bytes.NewReader(data), "linux/amd64", workspaceBaseInputs{}); err == nil || identity != "" {
				t.Fatalf("accepted invalid archive: %s %v", identity, err)
			}
		})
	}
}

func TestWorkspaceRuntimeExportRequiresSuccessfulExit(t *testing.T) {
	input := filepath.Join(t.TempDir(), "runtime.tar")
	if err := os.WriteFile(input, encodeRuntimeTar(t, runtimeTarFixture()), 0600); err != nil {
		t.Fatal(err)
	}
	for _, status := range []string{"0", "1"} {
		cmd := exec.Command("sh", "-c", `cat "$1"; printf 'BuildKit status' >&2; exit "$2"`, "test", input, status)
		identity, err := runWorkspaceRuntimeExport(t.Context(), cmd, "linux/amd64", workspaceBaseInputs{})
		if status == "0" && (err != nil || len(identity) != 64) || status == "1" && (err == nil || identity != "" || !strings.Contains(err.Error(), "BuildKit status")) {
			t.Fatalf("exit %s: %s %v", status, identity, err)
		}
	}
}

func TestWorkspaceRuntimeTarLimitIsUnmeasurable(t *testing.T) {
	var data bytes.Buffer
	writer := tar.NewWriter(&data)
	header := tar.Header{Name: "opt/pandbox/runtime/oversized", Typeflag: tar.TypeReg, Size: workspaceRuntimeTarLimit + 1}
	if err := writer.WriteHeader(&header); err != nil {
		t.Fatal(err)
	}
	if identity, err := hashWorkspaceRuntimeTar(&data, "linux/amd64", workspaceBaseInputs{}); identity != "" || !errors.Is(err, errWorkspaceRuntimeUnmeasurable) {
		t.Fatalf("oversized runtime was not rejected as unmeasurable: %q %v", identity, err)
	}
}

func TestWorkspaceRuntimeProbeRejectsImplicitContainerBuilder(t *testing.T) {
	t.Setenv("DOCKER_CONFIG", t.TempDir())
	binary := filepath.Join(t.TempDir(), "docker")
	script := "#!/bin/sh\n[ \"$*\" = 'buildx inspect default' ] || exit 1\nprintf 'Driver: docker-container\\n'\n"
	if err := os.WriteFile(binary, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	got, err := (BuildxBuilder{DockerBinary: binary}).probeWorkspaceRuntime(t.Context(), "linux/amd64", "sha256:base")
	var classified *ClassifiedError
	if got != "" || !errors.As(err, &classified) || classified.Code != "buildx_driver_unsupported" {
		t.Fatalf("default builder fallback was not refused before Solve: %q %v", got, err)
	}
}

func TestWorkspaceRuntimeProbeCachesSuccessAndPacesFailure(t *testing.T) {
	key := workspaceRuntimeKey{engine: t.TempDir(), platform: "linux/amd64", base: "base"}
	clock := time.Now()
	now := func() time.Time { return clock }
	probeErr := errors.New("temporary probe error")
	if got, err := cachedWorkspaceRuntimeIdentity(t.Context(), t.Context(), key, now, func() (string, error) { return "", probeErr }); got.outcome != "deferred" || got.attempts != 1 || err != nil {
		t.Fatalf("expected initial failure: %+v %v", got, err)
	}
	unexpectedProbe := func() (string, error) { t.Fatal("unexpected repeated probe"); return "", nil }
	if got, err := cachedWorkspaceRuntimeIdentity(t.Context(), t.Context(), key, now, unexpectedProbe); got.outcome != "deferred" || got.reason != "" || got.attempts != 1 || err != nil {
		t.Fatalf("retry pacing did not silently defer the probe: %+v %v", got, err)
	}
	clock = clock.Add(workspaceRuntimeRetryDelay)
	if got, err := cachedWorkspaceRuntimeIdentity(t.Context(), t.Context(), key, now, func() (string, error) { return "observed", nil }); got.identity != "observed" || got.attempts != 0 || err != nil {
		t.Fatalf("successful retry did not reset the budget: %+v %v", got, err)
	}
	if got, err := cachedWorkspaceRuntimeIdentity(t.Context(), t.Context(), key, now, unexpectedProbe); got.identity != "observed" || err != nil {
		t.Fatalf("successful observation not cached: %+v %v", got, err)
	}
	other := key
	other.engine = "another-engine"
	if got, err := cachedWorkspaceRuntimeIdentity(t.Context(), t.Context(), other, now, func() (string, error) { return "other", nil }); got.identity != "other" || err != nil {
		t.Fatalf("distinct Engine reused the cached identity: %+v %v", got, err)
	}
}

func TestWorkspaceRuntimeProbeDoesNotChargeConcurrentOrCanceledCalls(t *testing.T) {
	key := workspaceRuntimeKey{engine: t.TempDir(), platform: "linux/amd64", base: "base"}
	clock := time.Now()
	now := func() time.Time { return clock }
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	started := make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		_, err := cachedWorkspaceRuntimeIdentity(ctx, ctx, key, now, func() (string, error) {
			close(started)
			<-ctx.Done()
			return "", context.DeadlineExceeded
		})
		finished <- err
	}()
	<-started
	waitCtx, stopWaiting := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer stopWaiting()
	unexpected := func() (string, error) { t.Fatal("overlapping probe"); return "", nil }
	if got, err := cachedWorkspaceRuntimeIdentity(waitCtx, waitCtx, key, now, unexpected); got.attempts != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("overlapping call charged the budget or ignored its deadline: %+v %v", got, err)
	}
	cancel()
	if err := <-finished; !errors.Is(err, context.Canceled) {
		t.Fatalf("parent cancellation was lost: %v", err)
	}
	failed := func() (string, error) { return "", context.DeadlineExceeded }
	if got, err := cachedWorkspaceRuntimeIdentity(t.Context(), t.Context(), key, now, failed); got.reason != "runtime_probe_timeout" || got.attempts != 1 || err != nil {
		t.Fatalf("cancellation charged or delayed the next attempt: %+v %v", got, err)
	}
}

func TestWorkspaceRuntimeFallbackReopensOneMeasurement(t *testing.T) {
	for _, tc := range []struct {
		name  string
		key   workspaceRuntimeAttemptKey
		pause time.Duration
	}{
		{"base", workspaceRuntimeAttemptKey{base: workspaceRuntimeKey{engine: t.TempDir()}}, workspaceRuntimeFallbackDelay},
		{"image", workspaceRuntimeAttemptKey{image: artifact.Ref{BuildKey: t.TempDir(), Generation: 1}}, workspaceRuntimeRetryDelay},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := time.Now()
			now := func() time.Time { return clock }
			failed := func() (string, string, bool) { return "", "temporary_failure", false }
			for attempt := 1; attempt <= workspaceRuntimeAttemptLimit; attempt++ {
				if got, err := observeWorkspaceRuntime(t.Context(), t.Context(), tc.key, now, failed); err != nil || got.attempts != attempt {
					t.Fatalf("setup failure %d: %+v %v", attempt, got, err)
				}
				if attempt < workspaceRuntimeAttemptLimit {
					clock = clock.Add(workspaceRuntimeRetryDelay)
				}
			}
			clock = clock.Add(tc.pause - time.Millisecond)
			unexpected := func() (string, string, bool) { t.Error("unexpected measurement"); return "", "", false }
			if got, err := observeWorkspaceRuntime(t.Context(), t.Context(), tc.key, now, unexpected); err != nil || got.outcome != "fallback" || got.reason != "" {
				t.Fatalf("cooldown did not return quiet fallback: %+v %v", got, err)
			}
			clock = clock.Add(time.Millisecond)
			started, release, completed := make(chan struct{}), make(chan struct{}), make(chan workspaceRuntimeObservation, 1)
			go func() {
				got, _ := observeWorkspaceRuntime(t.Context(), t.Context(), tc.key, now, func() (string, string, bool) {
					close(started)
					<-release
					return failed()
				})
				completed <- got
			}()
			select {
			case <-started:
			case got := <-completed:
				t.Fatalf("fallback budget did not expire: %+v", got)
			}
			waitCtx, stop := context.WithTimeout(t.Context(), 100*time.Millisecond)
			other, err := observeWorkspaceRuntime(t.Context(), waitCtx, tc.key, now, unexpected)
			stop()
			close(release)
			owner := <-completed
			if err != nil || other.outcome != "fallback" || other.reason != "" || other.attempts != workspaceRuntimeAttemptLimit {
				t.Fatalf("caller blocked or reset the in-flight budget: %+v %v", other, err)
			}
			if owner.outcome != "fallback" || owner.reason != "temporary_failure" || owner.attempts != workspaceRuntimeAttemptLimit {
				t.Fatalf("failed recheck started a fresh budget: %+v", owner)
			}
			if got, err := observeWorkspaceRuntime(t.Context(), t.Context(), tc.key, now, unexpected); err != nil || got.outcome != "fallback" || got.reason != "" {
				t.Fatalf("failed recheck did not renew fallback: %+v %v", got, err)
			}
			clock = clock.Add(tc.pause)
			if got, err := observeWorkspaceRuntime(t.Context(), t.Context(), tc.key, now, func() (string, string, bool) { return "recovered", "", false }); err != nil || got.identity != "recovered" || got.attempts != 0 {
				t.Fatalf("successful recheck did not reset the budget: %+v %v", got, err)
			}
		})
	}
}
