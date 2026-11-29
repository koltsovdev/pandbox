//go:build toolintegration

package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// This test uses the real Docker Engine in the existing tools CI job.
// Follow the RUN's ancestry from the builder's own cgroup namespace. Its root
// is the builder cgroup, including on a Linux Engine with the systemd driver.
func TestManagedPreparationBuilderTransportAndLifecycle(t *testing.T) {
	base := os.Getenv("PANDBOX_TEST_MANAGED_BUILDER_BASE")
	prerequisite := os.Getenv("PANDBOX_TEST_MANAGED_BUILDER_PREREQUISITE")
	owner := os.Getenv("PANDBOX_TEST_MANAGED_BUILDER_OWNER")
	if base == "" || prerequisite == "" || owner == "" {
		t.Skip("isolated managed builder CI fixture required")
	}
	ctx, stop := context.WithTimeout(t.Context(), 65*time.Second)
	defer stop()
	t.Setenv("DOCKER_CONFIG", t.TempDir())
	t.Setenv("BUILDX_CONFIG", t.TempDir())
	var labels map[string]string
	if err := json.Unmarshal([]byte(os.Getenv("PANDBOX_RESOURCE_LABELS")), &labels); err != nil || len(labels) == 0 {
		t.Fatalf("CI resource ownership labels are required: %v", err)
	}
	b := BuildxBuilder{ManagedBuilder: true, BuilderOwner: owner, OwnerScope: owner, ImageLabels: labels}
	engine, err := b.inspectLocalEngine(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b.EngineID = engine.EngineID
	t.Logf("managed proof platform=%s containerd_store=%t", engine.Platform, engine.Containerd)
	m, err := b.managedBuilder()
	if err != nil {
		t.Fatal(err)
	}
	if err := b.InitializeManagedBuilder(ctx); err != nil {
		t.Fatal(err)
	}
	_, initial, err := b.currentManagedBuilder(ctx)
	if err != nil {
		t.Fatal(err)
	}
	inputs := []string{base, prerequisite}
	inputIDs := make(map[string]string, len(inputs))
	for _, ref := range inputs {
		image, err := b.inspectBuildInput(ctx, ref)
		if err != nil {
			t.Fatal(err)
		}
		inputIDs[ref] = image.ID
	}
	dir := t.TempDir()
	const marker = "pandbox-managed-builder-run-fixture"
	fixture := "FROM " + prerequisite + " AS prerequisites\n" +
		"FROM " + base + "\n" +
		"COPY --from=prerequisites /etc/os-release /managed-prerequisite-os-release\n" +
		"RUN --network=none test -s /managed-prerequisite-os-release && test -x /opt/pandbox/runtime/bin/pandbox-supervisor && " +
		`/bin/sh -c 'trap "exit 0" USR1; while :; do sleep 0.1; done' ` + marker + "\n"
	if err := os.WriteFile(filepath.Join(dir, "Dockerfile"), []byte(fixture), 0600); err != nil {
		t.Fatal(err)
	}
	spool := t.TempDir()
	var warmContexts []string
	var warmInputErr error

	a := Artifact{BuildKey: strings.Repeat("a", 64), BuildInputDigest: strings.Repeat("b", 64), Platform: engine.Platform, Claimant: owner, Generation: 1}
	locator := "pandbox-artifact:" + buildAttemptIdentity(a)
	solveCtx, cancelSolve := context.WithCancel(ctx)
	solve := &managedRunSolve{started: time.Now(), runStarted: make(chan struct{}), done: make(chan struct{})}
	t.Cleanup(func() {
		cancelSolve()
		cleanup, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		if t.Failed() {
			// The exact ID was ownership-checked before launch. Force removal
			// also ends a RUN that has not received the controller's signal.
			current, err := b.inspectManagedContainer(cleanup, m)
			if err != nil {
				t.Errorf("could not inspect fixture builder for cleanup: %v", err)
			} else if current != nil && current.ID == initial.ID {
				if out, err := runOwnedCommand(cleanup, exec.Command("docker", "container", "rm", "-f", initial.ID)); err != nil {
					t.Errorf("could not remove fixture builder: %v\n%s", err, out)
				}
			}
		}
		select {
		case <-solve.done:
		case <-cleanup.Done():
			t.Error("managed Solve did not exit within the fixture cleanup budget")
		}
		if image, err := b.inspectBuildInput(cleanup, locator); err == nil && image.Config.Labels["io.pandbox.artifact-owner"] == owner {
			_, _ = runOwnedCommand(cleanup, exec.Command("docker", "image", "rm", locator))
		}
	})
	var dispatched, emitted *MaterializationAttempt
	candidateReplyLost := errors.New("test worker restarted after Engine output")
	solveCtx = context.WithValue(solveCtx, materializationSinkKey{}, materializationSink(func(attempt *MaterializationAttempt) error {
		copy := *attempt
		if copy.Candidate != nil {
			emitted = &copy
			return candidateReplyLost
		}
		if copy.Dispatched && dispatched == nil {
			dispatched = &copy
			solve.log("materialization dispatched")
		}
		return nil
	}))
	recipe := LocalMaterializationRecipe{Artifact: a, Directory: dir, Arguments: []string{"--platform", engine.Platform, "--network", "none"}, Inputs: inputs, InputIDs: inputIDs}
	solveCtx = context.WithValue(solveCtx, buildxVertexObserverKey{}, buildxVertexObserver(func(event buildxStatus) {
		solve.observeVertex(event, marker)
	}))
	coldRecipe := recipe
	coldRecipe.observeOCIInputs = func(contexts []string) {
		warmContexts, warmInputErr = retainCIManagedContexts(contexts, spool)
		solve.log("OCI input layouts staged")
	}
	go func() {
		defer close(solve.done)
		_, solve.err = b.materializeLocal(solveCtx, coldRecipe)
	}()
	pid := solve.proveRunGroup(ctx, t, initial.ID, marker)
	blocked, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	err = b.InitializeManagedBuilder(blocked)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		solve.fail(t, "concurrent restart passed the active Solve fence: %v", err)
	}
	solve.requireInFlight(t)
	if out, err := runOwnedInspection(ctx, exec.Command("docker", "exec", initial.ID, "sh", "-ec", `kill -USR1 "$1"`, "release-run", pid)); err != nil {
		solve.fail(t, "could not release the observed RUN process: %v\n%s", err, out)
	}
	select {
	case <-solve.done:
		if !errors.Is(solve.err, candidateReplyLost) || dispatched == nil || emitted == nil {
			solve.fail(t, "expected lost publication confirmation after successful Solve: %v", solve.err)
		}
	case <-ctx.Done():
		solve.fail(t, "Solve did not publish after the RUN was released: %v", ctx.Err())
	}
	t.Logf("cold managed Solve progress:\n%s", solve.progress.Bytes())
	// An older release can inspect and resume the exact dispatched local alias.
	// It uses its own embedded cache for new builds, so exercise recovery only.
	older := b
	older.ManagedBuilder = false
	recipe.Artifact.Attempt = dispatched
	local, err := older.materializeLocal(ctx, recipe)
	if err != nil || local != *emitted.Candidate {
		t.Fatalf("rollback could not recover the in-flight local artifact: %+v, %v", local, err)
	}
	if err := b.InspectLocalImage(ctx, local); err != nil {
		t.Fatalf("rollback changed the previously built local image: %v", err)
	}
	metadata, err := os.ReadFile(filepath.Join(dir, "local-image-metadata.json"))
	if err != nil || b.verifyLocalExporterMetadata(ctx, local, metadata) != nil {
		t.Fatalf("loaded Engine image does not match BuildKit exporter metadata: %v", err)
	}
	if engine.Containerd {
		image, err := b.inspectBuildInput(ctx, local.ImageID)
		if err != nil || image.Descriptor == nil || image.Descriptor.Digest != local.ImageID {
			t.Fatalf("containerd output does not retain the exact Engine descriptor: %v", err)
		}
	}
	usage, err := runOwnedInspection(ctx, exec.Command("docker", "exec", initial.ID, "sh", "-ec",
		"cat /sys/fs/cgroup/memory.peak /sys/fs/cgroup/memory.events"))
	if err != nil {
		t.Fatal("could not observe managed BuildKit memory")
	}
	t.Logf("cold managed transport BuildKit memory peak and events:\n%s", usage)

	t.Setenv("BUILDX_CONFIG", t.TempDir())
	if err := b.InitializeManagedBuilder(ctx); err != nil {
		t.Fatal(err)
	}
	_, attached, err := b.currentManagedBuilder(ctx)
	if err != nil || attached.ID != initial.ID || !attached.usesState(m) {
		t.Fatalf("restart replaced the existing builder or cache: %v", err)
	}
	if out, err := runOwnedCommand(ctx, exec.Command("docker", "container", "stop", initial.ID)); err != nil {
		t.Fatalf("could not stop the managed builder: %v\n%s", err, out)
	}
	if err := b.Preflight(ctx); err != nil {
		t.Fatalf("preflight did not recover the stopped managed builder: %v", err)
	}
	_, recovered, err := b.currentManagedBuilder(ctx)
	if err != nil || recovered.ID != initial.ID || !recovered.usesState(m) {
		t.Fatalf("preflight replaced the stopped builder or its cache: %v", err)
	}
	warmArgs := []string{"buildx", "build", "--builder", m.name, "--platform", engine.Platform,
		"--network", "none", "--provenance=false", "--output=type=cacheonly", "--progress=plain"}
	if warmInputErr != nil || len(warmContexts) != 4 {
		t.Fatalf("cannot reuse verified input layouts: %v", warmInputErr)
	}
	warmArgs = append(warmArgs, warmContexts...)
	warm, err := runOwnedCommand(ctx, exec.Command("docker", append(warmArgs, dir)...))
	if err != nil || !managedRunWasCached(string(warm), marker) {
		t.Fatalf("reattached builder did not reuse the cold RUN: %v\n%s", err, warm)
	}
	// Model loss in the window after the managed preflight. An already
	// selected Buildx node must be incapable of bootstrapping itself.
	if _, err := runOwnedCommand(ctx, exec.Command("docker", "container", "rm", "-f", initial.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err := runOwnedCommand(ctx, exec.Command("docker", append(warmArgs, dir)...)); err == nil {
		t.Fatal("Buildx bootstrapped a missing managed builder inside Solve")
	}
	if current, err := b.inspectManagedContainer(ctx, m); err != nil || current != nil {
		t.Fatalf("failed Solve left an unexpected builder: %+v, %v", current, err)
	}
	if _, _, unlock, err := b.tryLockManagedSolve(ctx); !errors.Is(err, errManagedBuilderUnavailable) {
		if unlock != nil {
			unlock()
		}
		t.Fatalf("missing managed builder passed the Solve identity check: %v", err)
	}
	t.Logf("cold RUN, active-Solve fence, rollback recovery, warm reattach and no fallback passed on %s", engine.Platform)
}

func TestWorkerCanarySweepOnDocker(t *testing.T) {
	fixtureOwner := os.Getenv("PANDBOX_TEST_MANAGED_BUILDER_OWNER")
	if fixtureOwner == "" {
		t.Skip("isolated managed builder CI fixture required")
	}
	ctx, stop := context.WithTimeout(t.Context(), 45*time.Second)
	defer stop()
	t.Setenv("DOCKER_CONFIG", t.TempDir())
	t.Setenv("BUILDX_CONFIG", t.TempDir())
	var labels map[string]string
	if err := json.Unmarshal([]byte(os.Getenv("PANDBOX_RESOURCE_LABELS")), &labels); err != nil || len(labels) == 0 {
		t.Fatalf("CI resource ownership labels are required: %v", err)
	}
	b := BuildxBuilder{ManagedBuilder: true, BuilderOwner: fixtureOwner + "-canary",
		OwnerScope: fixtureOwner + "-mongo", ImageLabels: labels}
	engine, err := b.engineIdentity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b.EngineID = engine.EngineID
	if err := b.InitializeManagedBuilder(ctx); err != nil {
		t.Fatal(err)
	}
	aliases := map[string]string{}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		for ref, id := range aliases {
			local, missing, err := b.inspectArtifactImage(cleanup, ref)
			if err == nil && !missing && local.ImageID == id {
				if _, err := runOwnedCommand(cleanup, exec.Command(b.buildxCLI(), "image", "rm", "--no-prune", ref)); err != nil {
					t.Errorf("remove exact fixture tag: %v", err)
				}
			}
		}
	})
	seed := func(builder BuildxBuilder) (id, attemptID string) {
		t.Helper()
		image, err := builder.LocalCanary(ctx)
		if err != nil {
			t.Fatal(err)
		}
		inspect, err := builder.inspectBuildInput(ctx, image.ImageID)
		if err != nil {
			t.Fatal(err)
		}
		imageLabels := inspect.Config.Labels
		attemptID = imageLabels["io.pandbox.artifact-attempt"]
		if imageLabels["io.pandbox.artifact-owner"] != builder.OwnerScope ||
			imageLabels["io.pandbox.artifact-build-key"] != localCanaryBuildKey(builder.OwnerScope) ||
			!immutableDependencyID.MatchString("sha256:"+attemptID) {
			t.Fatal("canary fixture returned unexpected ownership")
		}
		aliases["pandbox-artifact:"+attemptID] = image.ImageID
		return image.ImageID, attemptID
	}
	id, attempt := seed(b)
	ownedFinal, ownedStage := "pandbox-artifact:"+attempt, managedOutputAlias(&MaterializationAttempt{ID: attempt})
	shared := "pandbox-shared-canary:" + attempt
	for _, tag := range []string{ownedStage, shared} {
		aliases[tag] = id
		if _, err := runOwnedCommand(ctx, exec.Command(b.buildxCLI(), "image", "tag", id, tag)); err != nil {
			t.Fatal(err)
		}
	}
	installer := b
	installer.OwnerScope = installer.BuilderOwner
	installerID, installerAttempt := seed(installer)
	installerTag := "pandbox-artifact:" + installerAttempt
	w := &Worker{builder: b, repository: &sweepProbeLease{}, now: time.Now}
	if err := w.builderMaterializerReady(ctx); err != nil {
		t.Fatal(err)
	}
	if err := w.BuildOne(ctx); err != nil {
		t.Fatal(err)
	}
	for _, tag := range []string{ownedFinal, ownedStage} {
		if _, missing, err := b.inspectArtifactImage(ctx, tag); err != nil || !missing {
			t.Fatalf("owned leaked alias survived the worker sweep: %s (missing=%t, err=%v)", tag, missing, err)
		}
	}
	for tag, expectedID := range map[string]string{shared: id, installerTag: installerID} {
		if local, missing, err := b.inspectArtifactImage(ctx, tag); err != nil || missing || local.ImageID != expectedID {
			t.Fatalf("sweep changed a shared or installer alias: %s (missing=%t, err=%v)", tag, missing, err)
		}
	}
}

func managedRunWasCached(progress, marker string) bool {
	var vertex string
	for _, line := range strings.Split(progress, "\n") {
		id, status, ok := strings.Cut(line, " ")
		if ok && strings.Contains(status, " RUN ") && strings.Contains(status, marker) {
			vertex = id
		} else if vertex != "" && vertex == id && status == "CACHED" {
			return true
		}
	}
	return false
}

// Retain the cold archives by hard link for the warm Solve. Both directories
// are in the test container's temporary filesystem.
func retainCIManagedContexts(args []string, destination string) ([]string, error) {
	retained := append([]string(nil), args...)
	for index := 1; index < len(retained); index += 2 {
		alias, locator, ok := strings.Cut(retained[index], "=oci-layout://")
		if !ok {
			return nil, errors.New("expected OCI context")
		}
		directory, digest, ok := strings.Cut(locator, "@")
		if !ok {
			return nil, errors.New("expected OCI manifest digest")
		}
		copy := filepath.Join(destination, filepath.Base(directory))
		if err := filepath.WalkDir(directory, func(path string, entry os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			name := filepath.Join(copy, strings.TrimPrefix(path, directory))
			if entry.IsDir() {
				return os.Mkdir(name, 0700)
			}
			return os.Link(path, name)
		}); err != nil {
			return nil, err
		}
		retained[index] = alias + "=oci-layout://" + copy + "@" + digest
	}
	return retained, nil
}

type managedRunSolve struct {
	started    time.Time
	progress   commandOutput
	runStarted chan struct{}
	markRun    sync.Once
	done       chan struct{}
	err        error // Read after done is closed.
}

func (s *managedRunSolve) log(message string) {
	fmt.Fprintf(&s.progress, "%s %s\n", time.Since(s.started).Round(time.Millisecond), message)
}

func (s *managedRunSolve) observeVertex(event buildxStatus, marker string) {
	switch {
	case event.Cached:
		s.log("cached " + event.Name)
	case event.Completed != nil:
		s.log("completed " + event.Name)
	case event.Started != nil:
		s.log("started " + event.Name)
		if strings.Contains(" "+event.Name, " RUN ") && strings.Contains(event.Name, marker) {
			s.markRun.Do(func() { close(s.runStarted) })
		}
	}
}

func (s *managedRunSolve) fail(t *testing.T, format string, args ...any) {
	t.Helper()
	t.Logf("managed Solve progress (elapsed since cold materialization began):\n%s", s.progress.Bytes())
	t.Fatalf(format, args...)
}

func (s *managedRunSolve) requireInFlight(t *testing.T) {
	t.Helper()
	select {
	case <-s.done:
		var failure *ClassifiedError
		if errors.As(s.err, &failure) {
			s.fail(t, "managed Solve failed before the controller released RUN: %v\n%s", s.err, failure.Details)
		}
		s.fail(t, "managed Solve ended before the controller released RUN: %v", s.err)
	default:
	}
}

func (s *managedRunSolve) proveRunGroup(ctx context.Context, t *testing.T, id, marker string) string {
	t.Helper()
	select {
	case <-s.runStarted:
	case <-s.done:
		s.requireInFlight(t)
	case <-ctx.Done():
		s.fail(t, "Buildx did not report the marked RUN starting before the fixture deadline: %v", ctx.Err())
	}

	// The marked shell stays in RUN until the caller releases it. SIGUSR1 is
	// signal 10 on both supported Linux architectures. Check its caught bit
	// before returning a PID that the caller will signal.
	const observe = `
for entry in /proc/[0-9]*/cmdline; do
    test -r "$entry" || continue
    command=$(tr '\000' ' ' 2>/dev/null < "$entry") || continue
    case "$command" in '/bin/sh -c trap '*" $1 ") ;; *) continue ;; esac
    process=${entry%/cmdline}
    pid=${process##*/}
    caught=$(sed -n 's/^SigCgt:[[:space:]]*//p' "$process/status" 2>/dev/null) || continue
    case "$caught" in ''|*[!0-9a-f]*) continue ;; esac
    test "$((0x$caught & 0x200))" -ne 0 || continue
    group=$(sed -n 's/^0:://p' "$process/cgroup")
    printf 'pid=%s\nrun=%s\n' "$pid" "$group"
    case "$group" in /buildkit/*) ;; *) exit 0 ;; esac
    while test -n "$group"; do
        cpu=$(cat "/sys/fs/cgroup$group/cpu.max") || exit 0
        memory=$(cat "/sys/fs/cgroup$group/memory.max") || exit 0
        printf '%s cpu=%s memory=%s\n' "$group" "$cpu" "$memory"
        group=${group%/*}
    done
    printf '/ cpu=%s memory=%s\n' "$(cat /sys/fs/cgroup/cpu.max)" "$(cat /sys/fs/cgroup/memory.max)"
    exit 0
done
`
	for {
		s.requireInFlight(t)
		out, err := runOwnedInspection(ctx, exec.Command("docker", "exec", id, "sh", "-c", observe, "pandbox-prove-run", marker))
		if err == nil && len(out) > 0 {
			pidLine, ancestry, _ := strings.Cut(string(out), "\n")
			pid, found := strings.CutPrefix(pidLine, "pid=")
			if !found || pid == "" || !strings.HasPrefix(ancestry, "run=/buildkit/") || !strings.Contains(ancestry, "\n/ cpu=100000 100000 memory=2147483648\n") {
				s.fail(t, "RUN started outside the capped BuildKit ancestry:\n%s", out)
			}
			t.Logf("RUN cgroup ancestry:\n%s", ancestry)
			return pid
		}
		select {
		case <-s.done:
			s.requireInFlight(t)
		case <-ctx.Done():
			s.fail(t, "Buildx started the RUN but no marked process was verified before the fixture deadline: %v (last inspection: %v)\n%s", ctx.Err(), err, out)
		case <-time.After(100 * time.Millisecond):
		}
	}
}
