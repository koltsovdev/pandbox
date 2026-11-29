package tools

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestRetentionStepIsExclusiveAndSkippedWhenBusy holds one retention step at
// its candidate read and runs a second preparation slot meanwhile, on the
// turn where maintenance goes before the ordinary claim. The second slot must
// reach the busy retention step, skip it without entering (statistics and
// cursor are owned by one step), and then make an ordinary claim while the
// first step is still held. A pass requested during the held step is not
// lost when the earlier pass ends.
func TestRetentionStepIsExclusiveAndSkippedWhenBusy(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var calls, overlaps atomic.Int32
	held := retentionTestArtifact("h-held", "2")
	repository := &retentionTestRepository{pass: RetentionPass{Requested: 1}, candidates: []Artifact{retentionTestArtifact("a-unheld", "1"), held},
		roots: RetentionRoots{Keys: map[string]string{held.BuildKey: "session"}, ConsumersCurrent: true}}
	repository.candidatesHook = func() {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
			return
		}
		select {
		case <-release:
		default:
			// A second step entered while the first one is held.
			overlaps.Add(1)
		}
	}
	worker := retentionTestWorker(t, repository, &retentionTestEngineBuilder{})
	// The first slot claims first and then holds retention; the second slot
	// gets the turn where maintenance, and so retention, goes first.
	worker.schedulingTurn = 1

	first := make(chan error, 1)
	go func() { first <- worker.BuildOne(context.Background()) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the first slot never reached retention")
	}
	if err := repository.RequestArtifactRetention(t.Context()); err != nil {
		t.Fatal(err)
	}
	repository.mu.Lock()
	before := len(repository.slotEvents)
	repository.mu.Unlock()
	second := make(chan error, 1)
	go func() { second <- worker.BuildOne(context.Background()) }()
	select {
	case err := <-second:
		if err != nil {
			t.Fatalf("second slot: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the second slot waited for the busy retention step")
	}
	repository.mu.Lock()
	secondSlot := slices.Clone(repository.slotEvents[before:])
	repository.mu.Unlock()
	if overlaps.Load() != 0 || !slices.Equal(secondSlot, []string{"maintenance", "claim"}) {
		t.Fatalf("overlapping steps=%d; the second slot did %v while retention was held, want maintenance then claim", overlaps.Load(), secondSlot)
	}
	select {
	case <-first:
		t.Fatal("the first step was not held while the second slot ran")
	default:
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatalf("first slot: %v", err)
	}

	for range 8 {
		if _, err := worker.retainOne(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	repository.mu.Lock()
	defer repository.mu.Unlock()
	if len(repository.evicted) != 1 || repository.evicted[0] != "a-unheld" {
		t.Fatalf("evicted = %v", repository.evicted)
	}
	if repository.pass.Requested != 2 || repository.pass.Completed != 2 {
		t.Fatalf("the pass requested during the held step was lost: %+v", repository.pass)
	}
}

// TestRetentionStopsWhenOwnershipIsLostDuringObservation lets the worker pass
// its initial ownership write, holds an Engine observation, hands the worker
// state to another instance (or makes ownership unconfirmable) and releases
// the observation. The step must neither evict, nor resolve an interrupted
// eviction, nor advance or complete the pass.
func TestRetentionStopsWhenOwnershipIsLostDuringObservation(t *testing.T) {
	for name, lose := range map[string]func(*retentionTestRepository, *Worker){
		"taken_over":    func(r *retentionTestRepository, _ *Worker) { r.owner = "other-worker" },
		"heartbeat":     func(_ *retentionTestRepository, w *Worker) { w.retentionOwnershipLost.Store(true) },
		"unconfirmable": func(r *retentionTestRepository, _ *Worker) { r.ownershipErr = errors.New("primary unavailable") },
	} {
		t.Run(name+"/eviction", func(t *testing.T) {
			repository := &retentionTestRepository{pass: RetentionPass{Requested: 1}, candidates: []Artifact{retentionTestArtifact("a", "1")}, roots: RetentionRoots{ConsumersCurrent: true}}
			builder := &retentionTestEngineBuilder{}
			worker := retentionTestWorker(t, repository, builder)
			repository.owner = worker.id
			builder.containersHook = func(context.Context) error {
				repository.mu.Lock()
				defer repository.mu.Unlock()
				lose(repository, worker)
				return nil
			}
			_, _ = worker.retainOne(t.Context())
			if len(repository.evicted) != 0 || repository.pass.Completed != 0 || repository.pass.Cursor != "" {
				t.Fatalf("a step without ownership changed state: evicted=%v pass=%+v", repository.evicted, repository.pass)
			}
		})
		t.Run(name+"/interrupted", func(t *testing.T) {
			interrupted := retentionTestArtifact("i", "9")
			repository := &retentionTestRepository{pass: RetentionPass{Requested: 1}, interrupted: &interrupted, roots: RetentionRoots{ConsumersCurrent: true}}
			builder := &retentionTestEngineBuilder{absent: true}
			worker := retentionTestWorker(t, repository, builder)
			repository.owner = worker.id
			builder.absentHook = func(context.Context) error {
				repository.mu.Lock()
				defer repository.mu.Unlock()
				lose(repository, worker)
				return nil
			}
			_, _ = worker.retainOne(t.Context())
			if len(repository.resolved) != 0 {
				t.Fatalf("a step without ownership resolved an interrupted eviction: %v", repository.resolved)
			}
		})
	}
	// Control: with ownership kept the same step evicts.
	repository := &retentionTestRepository{pass: RetentionPass{Requested: 1}, candidates: []Artifact{retentionTestArtifact("a", "1")}, roots: RetentionRoots{ConsumersCurrent: true}}
	worker := retentionTestWorker(t, repository, &retentionTestEngineBuilder{})
	repository.owner = worker.id
	_, _ = worker.retainOne(t.Context())
	if len(repository.evicted) != 1 {
		t.Fatalf("control step evicted %v", repository.evicted)
	}
}

// TestRetentionStepHasItsOwnObservationBudget holds the container inventory
// until the step budget ends. The step returns promptly without an eviction,
// leaves the pass open for a later attempt, and the same preparation slot
// goes on to ordinary work.
func TestRetentionStepHasItsOwnObservationBudget(t *testing.T) {
	repository := &retentionTestRepository{pass: RetentionPass{Requested: 1}, candidates: []Artifact{retentionTestArtifact("a", "1")}, roots: RetentionRoots{ConsumersCurrent: true}}
	builder := &retentionTestEngineBuilder{containersHook: func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}}
	worker := retentionTestWorker(t, repository, builder)
	worker.retentionStepBudget = 50 * time.Millisecond
	started := time.Now()
	if err := worker.BuildOne(t.Context()); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("the step outlived its budget: %v", elapsed)
	}
	repository.mu.Lock()
	defer repository.mu.Unlock()
	if len(repository.evicted) != 0 || repository.pass.Completed != 0 || repository.claims != 1 {
		t.Fatalf("evicted=%v pass=%+v claims=%d", repository.evicted, repository.pass, repository.claims)
	}
}

// TestRetentionKeepsTheAuthOwnerOutsideTheWarmSet runs the production
// retention policy and then the production selector on the same repository:
// Latest has no verified authentication owner, and only an older release can
// own Codex authentication.
func TestRetentionKeepsTheAuthOwnerOutsideTheWarmSet(t *testing.T) {
	config := ServiceConfig{BaseImage: "base", Platform: "linux/amd64", RecipeRevision: CurrentRecipeRevision}
	repository := &retentionTestRepository{pass: RetentionPass{Requested: 1}, roots: RetentionRoots{ConsumersCurrent: true}, artifacts: map[string]Artifact{}}
	for i, version := range []string{"0.159.0", "0.158.0", "0.157.0", "0.154.0", "0.153.0"} {
		release := Release{Tool: "codex", Version: version, SourceIdentity: "npm:" + version, Integrity: "sha512-" + version}
		repository.releases = append(repository.releases, release)
		a := retentionTestArtifact(BuildKey(release, config), string(rune('1'+i)))
		a.Tool, a.Version = "codex", version
		a.ProbeProfile = CodexProbeProfileV3
		owner := CapabilityResult{Status: CapabilityUnverified, ReasonCode: "owner_not_probed"}
		if version == "0.154.0" || version == "0.153.0" {
			owner = CapabilityResult{Status: CapabilityVerified}
		}
		a.CodexCapabilities = &CodexCapabilityReport{AuthOwner: owner}
		repository.artifacts[a.BuildKey] = a
		repository.candidates = append(repository.candidates, a)
	}
	slices.SortFunc(repository.candidates, func(a, b Artifact) int { return strings.Compare(a.BuildKey, b.BuildKey) })
	worker := retentionTestWorker(t, repository, &retentionTestEngineBuilder{})
	for range 10 {
		if _, err := worker.retainOne(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	var unrooted []string
	for _, index := range []int{1, 2, 4} {
		unrooted = append(unrooted, BuildKey(repository.releases[index], config))
	}
	slices.Sort(unrooted)
	if repository.pass.Completed != 1 || !slices.Equal(repository.evicted, unrooted) {
		t.Fatalf("evicted %v (want only the unrooted releases %v), pass %+v", repository.evicted, unrooted, repository.pass)
	}
	for _, key := range unrooted {
		delete(repository.artifacts, key)
	}
	service, err := NewCatalogService(repository, config)
	if err != nil {
		t.Fatal(err)
	}
	_, ref, err := service.ReadyForRole(t.Context(), "codex", "auth-owner")
	if err != nil || ref.BuildKey != BuildKey(repository.releases[3], config) {
		t.Fatalf("auth owner after retention: %+v %v", ref, err)
	}
}

// busyWorkRepository keeps every other kind of work permanently due: a
// capability retry, a verification, a cleanup and a queued build are always
// there, and each of them consumes the turn it gets. It records the kind of
// work every turn did.
type busyWorkRepository struct {
	retentionTestRepository
	turnWork []string
}

func (r *busyWorkRepository) did(kind string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.turnWork = append(r.turnWork, kind)
}
func (r *busyWorkRepository) ClaimArtifactCapabilityRetry(context.Context, string, time.Duration) (Artifact, bool, error) {
	r.did("capability_retry")
	return retentionTestArtifact("retry", "e"), true, nil
}
func (r *busyWorkRepository) CompleteArtifactCapabilityRetry(context.Context, string, string, int64, string, time.Duration) (bool, error) {
	return true, nil
}
func (r *busyWorkRepository) DeferArtifactCapabilityRetry(context.Context, string, string, int64, time.Duration, string) (bool, error) {
	return true, nil
}
func (r *busyWorkRepository) ArtifactVerificationCandidate(context.Context) (Artifact, bool, error) {
	r.did("verification")
	return retentionTestArtifact("verify", "f"), true, nil
}
func (r *busyWorkRepository) FinishArtifactVerification(context.Context, Artifact, *Failure) (bool, error) {
	return true, nil
}
func (r *busyWorkRepository) ArtifactCleanupCandidate(ctx context.Context) (Artifact, bool, error) {
	r.did("cleanup")
	return r.retentionTestRepository.ArtifactCleanupCandidate(ctx)
}
func (r *busyWorkRepository) ClaimArtifact(context.Context, string, time.Duration) (Artifact, bool, error) {
	r.did("build")
	r.mu.Lock()
	defer r.mu.Unlock()
	r.claims++
	return retentionTestArtifact("build", "d"), true, nil
}

// AdvanceArtifact ends the claimed build at once: the turn was spent on it.
func (r *busyWorkRepository) AdvanceArtifact(context.Context, string, string, int64, string, string) (bool, error) {
	return false, nil
}

type busyWorkBuilder struct{ retentionTestEngineBuilder }

func (*busyWorkBuilder) ReprobeCapabilities(context.Context, Artifact) (string, error) {
	return "", errors.New("probe still failing")
}
func (*busyWorkBuilder) VerifyArtifact(context.Context, Artifact) error {
	return &ClassifiedError{Class: FailureInfrastructure, Code: "engine_unavailable", Message: "Temporary Engine outage"}
}

// TestRetentionProgressesUnderContinuousCompetingWork keeps capability
// retries, verification, cleanup and builds due on every turn, and gives
// retention a finite pass of three pages with healthy observations. Retention
// must get a step on at least one of every eight consecutive turns, the pass
// must complete, every unheld candidate must be released, and queued
// preparation must still be claimed on every other turn.
func TestRetentionProgressesUnderContinuousCompetingWork(t *testing.T) {
	repository := &busyWorkRepository{retentionTestRepository: retentionTestRepository{pass: RetentionPass{Requested: 1}, roots: RetentionRoots{Keys: map[string]string{}, ConsumersCurrent: true}}}
	pending := retentionTestArtifact("cleanup", "c")
	pending.Status, pending.CleanupPending = ArtifactFailed, true
	repository.cleanup = &pending
	unheld := 0
	for i := range 2*retentionPageSize + 10 {
		a := retentionTestArtifact(fmt.Sprintf("candidate-%03d", i), "1")
		if i%5 == 0 {
			unheld++
		} else {
			repository.roots.Keys[a.BuildKey] = "session"
		}
		repository.candidates = append(repository.candidates, a)
	}
	worker, err := NewWorker(repository, []ReleaseProvider{providerStub{}}, &busyWorkBuilder{}, WorkerConfig{Service: ServiceConfig{BaseImage: "base", Platform: "linux/amd64"}})
	if err != nil {
		t.Fatal(err)
	}
	// A step evicts at most one candidate, and the pass ends with a step per
	// page, so the pass needs at most unheld + pages steps.
	steps := unheld + 3
	// The work each turn did: the last work recorded during the turn, or
	// retention, which records nothing in this repository.
	var turns []string
	for repository.pass.Completed == 0 && len(turns) < 2*sideWorkKinds*steps {
		repository.mu.Lock()
		before := len(repository.turnWork)
		repository.mu.Unlock()
		_ = worker.BuildOne(t.Context())
		repository.mu.Lock()
		work := "retention"
		if len(repository.turnWork) > before {
			work = repository.turnWork[len(repository.turnWork)-1]
		}
		repository.mu.Unlock()
		turns = append(turns, work)
	}
	repository.mu.Lock()
	defer repository.mu.Unlock()
	if repository.pass.Completed != 1 || len(repository.evicted) != unheld {
		t.Fatalf("after %d turns the pass is %+v with %d of %d evicted", len(turns), repository.pass, len(repository.evicted), unheld)
	}
	gap, longest, claims := 0, 0, 0
	for _, work := range turns {
		if work == "retention" {
			gap = 0
		} else if gap++; gap > longest {
			longest = gap
		}
		if work == "build" {
			claims++
		}
	}
	if longest >= 2*sideWorkKinds {
		t.Fatalf("retention waited %d turns in a row; the bound is %d", longest, 2*sideWorkKinds-1)
	}
	if claims < len(turns)/2 {
		t.Fatalf("queued preparation got %d of %d turns", claims, len(turns))
	}
	for _, kind := range []string{"capability_retry", "verification", "cleanup", "build", "retention"} {
		if !slices.Contains(turns, kind) {
			t.Fatalf("%s never got a turn: %v", kind, turns)
		}
	}
}
