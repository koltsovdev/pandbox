package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

type localMaterializerFixture struct {
	calls int
	step  dependencyStep
	err   error
}

func (b *localMaterializerFixture) Build(context.Context, Artifact) (string, string, error) {
	return "", "", nil
}
func (b *localMaterializerFixture) Preflight(context.Context) error { return nil }
func (b *localMaterializerFixture) CheckMaterializer(ctx context.Context, _ string, _ bool) (string, error) {
	b.calls++
	if b.step != "" {
		markMaterializerStep(ctx, b.step)
	}
	return "verified-local-id", b.err
}
func TestLocalStorageFailureStopsBuildsUntilExplicitRetry(t *testing.T) {
	now := time.Now()
	b := &localMaterializerFixture{}
	w := &Worker{builder: b, repository: workerRepositoryStub{}, now: func() time.Time { return now }, materializerObservation: &WorkerCondition{Code: "artifact_storage_full", Class: FailureConfiguration, Status: "unknown", ObservedAt: now.Add(-time.Minute), ValidUntil: now.Add(-time.Second)}}
	if err := w.builderMaterializerReady(t.Context()); err == nil || b.calls != 0 {
		t.Fatal("expired storage condition started another operation")
	}
	old := &RetryReceipt{CreatedAt: now.Add(-2 * time.Minute)}
	if err := w.builderMaterializerReady(context.WithValue(t.Context(), materializerRetryKey{}, old)); err == nil || b.calls != 0 {
		t.Fatal("historical receipt resumed exhausted storage")
	}
	fresh := &RetryReceipt{CreatedAt: now}
	if err := w.builderMaterializerReady(context.WithValue(t.Context(), materializerRetryKey{}, fresh)); err != nil || b.calls != 1 {
		t.Fatalf("explicit recovery check=%v calls=%d", err, b.calls)
	}
}

func TestConcurrentPreparationSharesOneMaterializerCanary(t *testing.T) {
	now := time.Now()
	builder := &localMaterializerFixture{}
	worker := &Worker{builder: builder, repository: workerRepositoryStub{}, now: func() time.Time { return now }}
	var jobs sync.WaitGroup
	for range 12 {
		jobs.Add(1)
		go func() {
			defer jobs.Done()
			if err := worker.builderMaterializerReady(t.Context()); err != nil {
				t.Error(err)
			}
		}()
	}
	jobs.Wait()
	if builder.calls != 1 {
		t.Fatalf("concurrent canary executions=%d", builder.calls)
	}
}

func managedPublicationFixture(t *testing.T) (BuildxBuilder, string, string) {
	t.Helper()
	builder, _, root := managedLifecycleFixture(t, "new-running", "empty", true)
	builder.OwnerScope = "installation"
	aliases := filepath.Join(root, "aliases")
	if err := os.Mkdir(aliases, 0700); err != nil {
		t.Fatal(err)
	}
	const imageID = "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	t.Setenv("PANDBOX_TEST_DIGEST", imageID)
	fixture, err := os.ReadFile(builder.DockerBinary)
	if err != nil {
		t.Fatal(err)
	}
	const images = `#!/bin/sh
root=${0%/*}
image='` + imageID + `'
case "$1 $2" in
 'image inspect')
  case "$5" in
   pandbox-build-base:*|pandbox-build-prerequisite:*) echo "Error: No such image: $5" >&2; exit 1;;
   pandbox-artifact:*|pandbox-unverified-artifact:*)
    if [ ! -f "$root/aliases/$5" ]; then printf 'Error: No such image: %s\n' "$5" >&2; exit 1; fi
    if [ "$4" = '{{.Id}}' ]; then cat "$root/aliases/$5"; else cat "$root/local-image-fixture.json"; fi
    exit;;
   "$image")
    for alias in "$root"/aliases/pandbox-artifact:*; do
     if [ "$(cat "$alias")" = "$image" ]; then
      printf '{"RepoTags":["%s"],%s\n' "${alias##*/}" "$(cut -c2- "$root/local-image-fixture.json")"
      exit
     fi
    done
    printf 'Error: No such image: %s\n' "$5" >&2; exit 1;;
  esac;;
 'image tag')
  [ "$3" = "$image" ] || exit 92
  printf '%s' "$3" > "$root/aliases/$4"
  printf '%s\n' "$4" >> "$root/publications"
  exit;;
 'image rm')
  if [ "$3" = --no-prune ]; then shift; fi
  rm "$root/aliases/$3"; exit;;
 'buildx build')
`
	const solve = `
while [ "$#" -gt 1 ]; do
 if [ "$1" = -t ]; then printf '%s' "$fixture_id" > "$root/aliases/$2"; exit; fi
 shift
done
exit 93
`
	script := images + strings.TrimPrefix(localDockerFixtureScript(solve), "#!/bin/sh\n") +
		";;\nesac\n" + strings.TrimPrefix(string(fixture), "#!/bin/sh\n")
	if err := os.WriteFile(builder.DockerBinary, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	return builder, root, imageID
}

func TestManagedMaterializerCanaryIgnoresLegacyLocator(t *testing.T) {
	builder, root, imageID := managedPublicationFixture(t)
	legacy := Artifact{BuildKey: sha256Hex([]byte(builder.OwnerScope + "local-canary")), Claimant: builder.OwnerScope}
	legacyLocator := "pandbox-artifact:" + buildAttemptIdentity(legacy)
	legacyID := "sha256:" + strings.Repeat("a", 64)
	aliases := filepath.Join(root, "aliases")
	if err := os.WriteFile(filepath.Join(aliases, legacyLocator), []byte(legacyID), 0600); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		worker := &Worker{builder: builder, repository: workerRepositoryStub{}, now: time.Now}
		if err := worker.builderMaterializerReady(t.Context()); err != nil || worker.materializerImage != imageID {
			t.Fatalf("write probe %d did not become ready: %v", i+1, err)
		}
		remaining, err := os.ReadDir(aliases)
		if err != nil || len(remaining) != 1 || remaining[0].Name() != legacyLocator {
			t.Fatalf("write probe %d left new aliases or removed the legacy alias: %v, %v", i+1, remaining, err)
		}
		if contents, err := os.ReadFile(filepath.Join(aliases, legacyLocator)); err != nil || string(contents) != legacyID {
			t.Fatalf("write probe %d changed the legacy alias: %q, %v", i+1, contents, err)
		}
	}
	publications, err := os.ReadFile(filepath.Join(root, "publications"))
	locators := strings.Fields(string(publications))
	if err != nil || len(locators) != 2 || locators[0] == locators[1] {
		t.Fatalf("expected two distinct canary locators: %q, %v", publications, err)
	}
}

func TestMaterializerConditionCoalescesFreshAndCachedFailures(t *testing.T) {
	now := time.Now()
	builder := &localMaterializerFixture{step: probeImport, err: errors.New("PRIVATE_CANARY_ERROR")}
	repo := &dependencyBudgetRepository{artifact: Artifact{
		BuildKey: strings.Repeat("a", 64), CycleDeadline: now.Add(time.Minute), Status: ArtifactBuilding, Generation: 1,
	}}
	worker, err := NewWorker(repo, []ReleaseProvider{providerStub{}}, builder, WorkerConfig{Service: ServiceConfig{BaseImage: "base"}})
	if err != nil {
		t.Fatal(err)
	}
	worker.now = func() time.Time { return now }
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	defer slog.SetDefault(previous)

	check := func(cached bool, code string, class FailureClass) {
		t.Helper()
		var failure *blockedDependency
		if err := worker.BuildOne(t.Context()); !errors.As(err, &failure) || failure.cached != cached ||
			failure.Code != code || failure.Class != class || failure.condition.probeStep != builder.step {
			t.Fatalf("dependency failure = %+v, err=%v, want %s (cached=%v)", failure, err, code, cached)
		}
	}
	check(false, "materializer_import_failed", FailureInfrastructure)
	check(true, "materializer_import_failed", FailureInfrastructure)
	now = now.Add(16 * time.Second)
	check(false, "materializer_import_failed", FailureInfrastructure)
	if builder.calls != 2 || repo.started != 0 || repo.deferred != 3 {
		t.Fatalf("canary=%d started=%d deferred=%d", builder.calls, repo.started, repo.deferred)
	}
	builder.step = probeInspect
	builder.err = &ClassifiedError{Class: FailureBuild, Code: "artifact_inspect_invalid", Details: "PRIVATE_CLI_OUTPUT", Message: "PRIVATE_CLI_MESSAGE"}
	now = now.Add(16 * time.Second)
	check(false, "artifact_inspect_invalid", FailureBuild)
	builder.err = nil
	now = now.Add(16 * time.Second)
	if err := worker.builderMaterializerReady(t.Context()); err != nil {
		t.Fatal(err)
	}

	output := logs.String()
	if strings.Count(output, `"event":"tool_preparation_dependency"`) != 3 ||
		strings.Count(output, `"outcome":"blocked"`) != 2 || !strings.Contains(output, `"outcome":"recovered"`) {
		t.Fatalf("wanted only block, changed block and recovery:\n%s", output)
	}
	for _, expected := range []string{`"probe":"materializer"`, `"probe_step":"local_import"`, `"probe_step":"image_inspect"`, `"probe_duration_ms":`, `"cached":false`} {
		if !strings.Contains(output, expected) {
			t.Fatalf("missing %s:\n%s", expected, output)
		}
	}
	for _, forbidden := range []string{"PRIVATE_", "operation_failed", "build_failed", "tool_worker_operation"} {
		if strings.Contains(output, forbidden) {
			t.Fatalf("unexpected %s:\n%s", forbidden, output)
		}
	}
}

func TestLocalCanaryInspectionUsesStdoutAndClassifiesFailure(t *testing.T) {
	for _, tc := range []struct {
		name, code string
		class      FailureClass
	}{
		{name: "warning with valid JSON"},
		{name: "valid JSON above the diagnostic tail limit"},
		{name: "inspection output overflow", code: "docker_inspect_output_too_large", class: FailureInfrastructure},
		{name: "malformed JSON", code: "artifact_inspect_invalid", class: FailureBuild},
		{name: "storage full", code: "artifact_storage_full", class: FailureConfiguration},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("BUILDX_CONFIG", dir)
			t.Setenv("PANDBOX_TEST_INSPECT_CASE", tc.name)
			t.Setenv("PANDBOX_TEST_INSPECT_OVERFLOW", strconv.Itoa(machineOutputLimit+1))
			t.Setenv("PANDBOX_TEST_DIGEST", "sha256:"+strings.Repeat("d", 64))
			const inspect = "if [ \"$1 $2\" = 'image inspect' ]; then\n"
			fixture := localDockerFixtureScript("#!/bin/sh\nexit 0\n")
			if !strings.Contains(fixture, inspect) {
				t.Fatal("Docker fixture must install the inspection overrides")
			}
			script := strings.Replace(fixture, inspect, inspect+`
 if [ "$5" = "$PANDBOX_TEST_DIGEST" ]; then cat "$(dirname "$0")/local-image-fixture.json"; exit 0; fi
 case "$PANDBOX_TEST_INSPECT_CASE" in
 'warning with valid JSON') printf 'PRIVATE_CLI_WARNING\n' >&2 ;;
 'valid JSON above the diagnostic tail limit')
  for arg in "$@"; do last="$arg"; done
  case "$last" in
   pandbox-artifact:*) cat "$(dirname "$0")/local-image-fixture.json"; head -c 20000 /dev/zero | tr '\000' ' '; exit 0 ;;
  esac ;;
 'inspection output overflow') head -c "$PANDBOX_TEST_INSPECT_OVERFLOW" /dev/zero; exit 0 ;;
 'malformed JSON') printf 'PRIVATE_INVALID_JSON\n'; exit 0 ;;
 'storage full') printf 'no space left on device: PRIVATE_CLI_OUTPUT\n' >&2; exit 1 ;;
 esac
`, 1)
			binary := filepath.Join(dir, "docker")
			if err := os.WriteFile(binary, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			worker := &Worker{builder: BuildxBuilder{DockerBinary: binary, OwnerScope: "fixture"}, repository: workerRepositoryStub{}, now: time.Now}
			err := worker.builderMaterializerReady(t.Context())
			if tc.code == "" {
				if err != nil || worker.materializerImage == "" {
					t.Fatalf("successful canary with stderr warning: %v", err)
				}
				return
			}
			var blocked *blockedDependency
			if !errors.As(err, &blocked) || blocked.Code != tc.code || blocked.Class != tc.class ||
				blocked.condition.probeStep != probeInspect || strings.Contains(err.Error(), "PRIVATE_") {
				t.Fatalf("expected safe inspection failure %s/%s, got %+v, err=%v", tc.code, tc.class, blocked, err)
			}
		})
	}
}

func TestWorkerTempSpaceFailureRemainsOnAutomaticBackoff(t *testing.T) {
	now := time.Now()
	builder := &localMaterializerFixture{
		step: probeCanarySetup,
		err:  &os.PathError{Op: "mkdir", Path: "PRIVATE_TMP_DIR", Err: syscall.ENOSPC},
	}
	repository := &dependencyBudgetRepository{
		artifact: Artifact{Status: ArtifactBuilding, CycleDeadline: now.Add(time.Minute), Generation: 1},
	}
	w := &Worker{builder: builder, repository: repository, now: func() time.Time { return now }}
	var blocked *blockedDependency
	err := w.BuildOne(t.Context())
	if !errors.As(err, &blocked) || blocked.Code != "builder_local_space_full" ||
		repository.deferredFailure.Class != FailureInfrastructure || repository.started != 0 ||
		strings.Contains(blocked.Error(), "PRIVATE_TMP_DIR") {
		t.Fatalf("temporary storage should defer automatically: blocked=%v failure=%+v executions=%d",
			err, repository.deferredFailure, repository.started)
	}

	// Freeing the worker's temp directory is enough. Unlike a Docker storage
	// stop fence, this condition permits a fresh probe without a Retry receipt.
	builder.err = nil
	now = now.Add(probeConditionTimeout + time.Second)
	if err := w.builderMaterializerReady(t.Context()); err != nil || builder.calls != 2 {
		t.Fatalf("temporary directory did not recover without manual Retry: err=%v calls=%d", err, builder.calls)
	}
}

type preparationProbeLeaseError struct{ dependencyBudgetRepository }

func (*preparationProbeLeaseError) AcquirePreparationProbe(context.Context, string, time.Duration) (bool, error) {
	return false, errors.New("PRIVATE_PROBE_LEASE_FAILURE")
}

func (*preparationProbeLeaseError) ReleasePreparationProbe(context.Context, string) error {
	return errors.New("cannot release an unacquired probe")
}

func TestPreparationProbeLeaseFailureHasSafeReason(t *testing.T) {
	now := time.Now()
	builder := &localMaterializerFixture{}
	repo := &preparationProbeLeaseError{dependencyBudgetRepository{artifact: Artifact{
		Status: ArtifactBuilding, CycleDeadline: now.Add(time.Minute), Generation: 1,
	}}}
	w := &Worker{builder: builder, repository: repo, now: func() time.Time { return now }}
	err := w.BuildOne(t.Context())
	if err == nil || strings.Contains(err.Error(), "PRIVATE_") || repo.deferredFailure.Code != "builder_probe_lease_unavailable" ||
		repo.deferredFailure.Class != FailureInfrastructure || repo.started != 0 || builder.calls != 0 {
		t.Fatalf("lease failure was not classified before a probe: err=%v, deferred=%+v, started=%d, probes=%d",
			err, repo.deferredFailure, repo.started, builder.calls)
	}
}

func TestLocalCanaryCleanupDoesNotReturnInspectionStderr(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "docker")
	image := "sha256:" + strings.Repeat("a", 64)
	const secret = "https://name:PRIVATE_ACCESS_TOKEN@example.invalid/image?secret=PRIVATE_QUERY"
	script := `#!/bin/sh
case "$1 $2" in
 'info --format') printf '%s\n' '{"ID":"test-engine","OSType":"linux","Architecture":"x86_64"}';;
 'image inspect')
  if [ -f "$0.inspected" ]; then
   printf 'permission denied for %s\n' '` + secret + `' >&2
   exit 1
  fi
  touch "$0.inspected"
  printf '%s\n' '{"Id":"` + image + `","Os":"linux","Architecture":"amd64"}';;
 *) exit 2;;
esac
`
	if err := os.WriteFile(binary, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	builder := BuildxBuilder{DockerBinary: binary, OwnerScope: "fixture"}
	err := builder.CleanupLocalCanary(t.Context(), localTestImage(image))
	var classified *ClassifiedError
	if !errors.As(err, &classified) || classified.Code != "artifact_operation_denied" ||
		classified.Details != "" || strings.Contains(err.Error(), "PRIVATE_") {
		t.Fatalf("second inspection did not return a safe permission failure: %+v, err=%v", classified, err)
	}
}

func TestCanarySweepUntagsOnlyExactOwnedAliases(t *testing.T) {
	b, _, root := canarySweepFixture(t, "empty")
	key := localCanaryBuildKey(b.OwnerScope)
	valid := strings.Repeat("1", 64)
	final, staged := "pandbox-artifact:"+valid, "pandbox-unverified-artifact:"+valid
	other := "preserved:also-tagged"
	seedCanarySweepImage(t, root, "sha256:"+strings.Repeat("a", 64),
		b.OwnerScope, key, valid, "amd64", final, staged, other)

	foreign := strings.Repeat("2", 64)
	installerTag := "pandbox-artifact:" + foreign
	seedCanarySweepImage(t, root, "sha256:"+strings.Repeat("b", 64),
		b.BuilderOwner, localCanaryBuildKey(b.BuilderOwner), foreign, "amd64", installerTag)
	ordinary := strings.Repeat("3", 64)
	ordinaryTag := "pandbox-artifact:" + ordinary
	seedCanarySweepImage(t, root, "sha256:"+strings.Repeat("c", 64),
		b.OwnerScope, strings.Repeat("e", 64), ordinary, "amd64", ordinaryTag)
	wrongPlatform := strings.Repeat("4", 64)
	platformTag := "pandbox-artifact:" + wrongPlatform
	seedCanarySweepImage(t, root, "sha256:"+strings.Repeat("d", 64),
		b.OwnerScope, key, wrongPlatform, "arm64", platformTag)
	wrongAlias := "pandbox-unverified-artifact:" + strings.Repeat("6", 64)
	seedCanarySweepImage(t, root, "sha256:"+strings.Repeat("e", 64),
		b.OwnerScope, key, strings.Repeat("5", 64), "amd64", wrongAlias)

	if removed, err := b.sweepLocalCanaryAliases(t.Context()); err != nil || removed != 2 {
		t.Fatalf("owned canary aliases removed=%d err=%v", removed, err)
	}
	if got := managedFixtureOperations(t, root); got != "history\nuntag "+final+"\nuntag "+staged+"\n" {
		t.Fatalf("unexpected Docker mutations %q", got)
	}
	for _, tag := range []string{other, installerTag, ordinaryTag, platformTag, wrongAlias} {
		if _, err := os.Stat(filepath.Join(root, "tags", tag)); err != nil {
			t.Fatalf("lost unrelated alias %s: %v", tag, err)
		}
	}
}

func TestCanarySweepRefusesInFlightOrUnconfirmedAliases(t *testing.T) {
	for _, scenario := range []string{"held shared lock", "running solve", "unknown history", "changed alias", "installer invocation"} {
		t.Run(scenario, func(t *testing.T) {
			history := "empty"
			if scenario == "running solve" {
				history = "always"
			} else if scenario == "unknown history" {
				history = "broken"
			}
			b, managed, root := canarySweepFixture(t, history)
			attempt := strings.Repeat("1", 64)
			tag := "pandbox-unverified-artifact:" + attempt
			seedCanarySweepImage(t, root, "sha256:"+strings.Repeat("a", 64),
				b.OwnerScope, localCanaryBuildKey(b.OwnerScope), attempt, "amd64", tag)
			switch scenario {
			case "held shared lock":
				unlock, err := managed.acquire(t.Context(), unix.LOCK_SH)
				if err != nil {
					t.Fatal(err)
				}
				defer unlock()
			case "changed alias":
				seedCanarySweepImage(t, root, "sha256:"+strings.Repeat("f", 64),
					b.OwnerScope, localCanaryBuildKey(b.OwnerScope), attempt, "amd64", tag)
			case "installer invocation":
				b.OwnerScope = b.BuilderOwner
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			removed, err := b.sweepLocalCanaryAliases(ctx)
			if removed != 0 || (err == nil) != (scenario == "installer invocation") {
				t.Fatalf("unexpected sweep outcome: removed=%d err=%v", removed, err)
			}
			observed := managedFixtureOperations(t, root)
			if (scenario == "running solve" || scenario == "unknown history") && !strings.Contains(observed, "history\n") {
				t.Fatal("sweep never observed the managed builder history")
			}
			if strings.Contains(observed, "untag") {
				t.Fatalf("unconfirmed alias was removed: %q", observed)
			}
		})
	}
}

func canarySweepFixture(t *testing.T, history string) (BuildxBuilder, managedBuilder, string) {
	t.Helper()
	b, m, root := managedLifecycleFixture(t, "new-running", history, true)
	b.OwnerScope = "mongo-installation"
	if err := os.WriteFile(filepath.Join(root, "canary-key"), []byte(localCanaryBuildKey(b.OwnerScope)), 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"images", "tags"} {
		if err := os.Mkdir(filepath.Join(root, name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	running := filepath.Join(root, "new-running")
	raw, err := os.ReadFile(running)
	if err != nil {
		t.Fatal(err)
	}
	raw = bytes.Replace(raw, []byte(`"Running":true`), []byte(`"Running":true,"StartedAt":"fixture-incarnation"`), 1)
	if err := os.WriteFile(running, raw, 0600); err != nil {
		t.Fatal(err)
	}
	fixture, err := os.ReadFile(b.DockerBinary)
	if err != nil {
		t.Fatal(err)
	}
	const docker = `#!/bin/sh
root=${0%/*}
case "$1 $2" in
 'image ls')
    [ "$*" = "image ls --no-trunc --quiet --filter label=io.pandbox.artifact-owner=mongo-installation --filter label=io.pandbox.artifact-build-key=$(cat "$root/canary-key")" ] || exit 90
    for file in "$root"/images/*; do echo "${file##*/}"; done; exit 0;;
 'image inspect')
    ref=$5
    case "$ref" in sha256:*) ;; *) ref=$(cat "$root/tags/$ref") || exit 91;; esac
    cat "$root/images/$ref"; exit $?;;
 'image rm')
    [ "$#" -eq 4 ] && [ "$3" = --no-prune ] && [ -f "$root/tags/$4" ] || exit 92
    rm "$root/tags/$4"
    printf 'untag %s\n' "$4" >>"$root/operations"
    exit 0;;
esac
`
	if err := os.WriteFile(b.DockerBinary, []byte(docker+strings.TrimPrefix(string(fixture), "#!/bin/sh\n")), 0700); err != nil {
		t.Fatal(err)
	}
	return b, m, root
}

func seedCanarySweepImage(t *testing.T, root, id, owner, key, attempt, arch string, tags ...string) {
	t.Helper()
	image := map[string]any{
		"Id": id, "Os": "linux", "Architecture": arch, "RepoTags": tags,
		"Config": map[string]any{"Labels": map[string]string{
			"io.pandbox.artifact-owner": owner, "io.pandbox.artifact-build-key": key, "io.pandbox.artifact-attempt": attempt,
		}},
	}
	raw, err := json.Marshal(image)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "images", id), raw, 0600); err != nil {
		t.Fatal(err)
	}
	for _, tag := range tags {
		if err := os.WriteFile(filepath.Join(root, "tags", tag), []byte(id), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

type sweepProbeFixture struct {
	localMaterializerFixture
	sweep func(context.Context) (int, error)
}

func (b *sweepProbeFixture) Build(_ context.Context, artifact Artifact) (string, string, error) {
	image := localTestImage("sha256:" + strings.Repeat("d", 64))
	evidence, err := json.Marshal(ArtifactEvidence{
		SchemaVersion: CapabilityEvidenceVersion, LocalImage: image, Image: image.ImageID,
		BuildKey: artifact.BuildKey, Tool: artifact.Tool, Platform: artifact.Platform,
	})
	return image.ImageID, string(evidence), err
}

func (b *sweepProbeFixture) sweepLocalCanaryAliases(ctx context.Context) (int, error) {
	return b.sweep(ctx)
}

type sweepProbeLease struct {
	dependencyBudgetRepository
	held      bool
	completed int
}

func (r *sweepProbeLease) AcquirePreparationProbe(context.Context, string, time.Duration) (bool, error) {
	r.held = true
	return true, nil
}

func (r *sweepProbeLease) ReleasePreparationProbe(context.Context, string) error {
	r.held = false
	return nil
}

func (r *sweepProbeLease) CompleteArtifact(context.Context, string, string, int64, string, string) (bool, error) {
	r.completed++
	return true, nil
}

func TestWorkerCanarySweepHoldsProbeLeaseAndPreservesReadiness(t *testing.T) {
	repo := &sweepProbeLease{}
	b := &sweepProbeFixture{}
	w := &Worker{builder: b, repository: repo, now: time.Now}
	swept := false
	b.sweep = func(ctx context.Context) (int, error) {
		defer func() { swept = true }()
		if !repo.held || b.calls != 1 || w.materializerObservation.Status != "ready" {
			t.Fatal("sweep did not follow the completed write probe under its lease")
		}
		if w.observationMu.TryLock() {
			w.observationMu.Unlock()
			t.Fatal("sweep ran outside the preparation observation mutex")
		}
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > canarySweepBudget {
			t.Fatal("sweep has no independent deadline")
		}
		return 0, errors.New("injected uncertain sweep")
	}
	if err := w.builderMaterializerReady(t.Context()); err != nil || swept || repo.held || w.materializerImage != "verified-local-id" {
		t.Fatalf("readiness=%v, swept=%v, lease held=%v, image=%q", err, swept, repo.held, w.materializerImage)
	}
	if err := w.BuildOne(t.Context()); err != nil || !swept || repo.held || repo.started != 0 {
		t.Fatalf("maintenance=%v, swept=%v, lease held=%v, claims started=%d", err, swept, repo.held, repo.started)
	}
	w.repository, w.materializerObservation = workerRepositoryStub{}, nil
	swept = false
	if err := w.builderMaterializerReady(t.Context()); err != nil || w.sweepCanarySideTurn(t.Context()) || swept {
		t.Fatalf("unleased readiness=%v, swept=%v", err, swept)
	}
}

func TestWorkerCanarySweepDoesNotSpendClaimDeadline(t *testing.T) {
	now := time.Now()
	repo := &sweepProbeLease{dependencyBudgetRepository: dependencyBudgetRepository{
		artifact: Artifact{BuildKey: strings.Repeat("a", 64), Tool: "glab", Generation: 1,
			Status: ArtifactBuilding, Platform: "linux/amd64", CycleDeadline: now.Add(time.Second)},
	}}
	b := &sweepProbeFixture{}
	sweeps := 0
	b.sweep = func(context.Context) (int, error) {
		sweeps++
		now = now.Add(2 * time.Second)
		return 1, nil
	}
	w, err := NewWorker(repo, []ReleaseProvider{providerStub{}}, b, WorkerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	w.now = func() time.Time { return now }
	if err := w.BuildOne(t.Context()); err != nil || sweeps != 0 || repo.started != 1 || repo.completed != 1 {
		t.Fatalf("sweep consumed the active artifact deadline: err=%v sweeps=%d started=%d published=%d",
			err, sweeps, repo.started, repo.completed)
	}
}
