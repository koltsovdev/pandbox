package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/session"
)

type profileArtifactQueue struct {
	workerRepositoryStub
	artifacts map[string]Artifact
}

func (r *profileArtifactQueue) EnsureArtifact(_ context.Context, artifact Artifact, _ int) (Artifact, bool, error) {
	if existing, found := r.artifacts[artifact.BuildKey]; found {
		return existing, false, nil
	}
	r.artifacts[artifact.BuildKey] = artifact
	return artifact, true, nil
}

type profileWorkerStore struct {
	environmentProfileWorkerRepository
	profile             environment.Profile
	queue               *profileArtifactQueue
	failures            []string
	preparationFailures []Failure
	artifactErr         error
}

func (s *profileWorkerStore) SetEnvironmentDesiredCAS(_ context.Context, id string, revision int64, resolution environment.Resolution, _ time.Time) (bool, error) {
	if id != s.profile.ID || revision != s.profile.Revision {
		return false, nil
	}
	s.profile.Desired = &resolution
	s.profile.FrozenInput = resolution.FrozenInput
	s.profile.Status = "preparing"
	return true, nil
}
func (s *profileWorkerStore) ClearEnvironmentFrozenInputCAS(context.Context, string, int64, string) (bool, error) {
	s.profile.FrozenInput = nil
	return true, nil
}
func (s *profileWorkerStore) Artifact(_ context.Context, key string) (Artifact, error) {
	if s.artifactErr != nil {
		return Artifact{}, s.artifactErr
	}
	artifact, found := s.queue.artifacts[key]
	if !found {
		return Artifact{}, session.ErrToolUnavailable
	}
	return artifact, nil
}
func (s *profileWorkerStore) FailEnvironmentResolutionCAS(_ context.Context, observed environment.Profile, reason string, _ time.Time) (bool, error) {
	id, revision, fingerprint := observed.ID, observed.Revision, ""
	if observed.Desired != nil {
		fingerprint = observed.Desired.EnvironmentFingerprint
	}
	if id != s.profile.ID || revision != s.profile.Revision || (s.profile.Desired == nil) != (fingerprint == "") {
		return false, nil
	}
	if s.profile.Desired != nil && s.profile.Desired.EnvironmentFingerprint != fingerprint {
		return false, nil
	}
	s.profile.Status, s.profile.Failure = "failed", reason
	s.failures = append(s.failures, reason)
	return true, nil
}

func (s *profileWorkerStore) ClaimEnvironmentPreparation(_ context.Context, p environment.Profile, stage, target, owner string, now time.Time) (environment.PreparationWork, bool, error) {
	work := environment.PreparationWork{Stage: stage, Target: target, Phase: "running", Claimant: owner, Fence: 1, Attempts: 1, StartedAt: now, Deadline: now.Add(12 * time.Minute), LeaseUntil: now.Add(4*time.Minute + 10*time.Second), UpdatedAt: now}
	if s.profile.Work != nil {
		work.Fence = s.profile.Work.Fence + 1
	}
	s.profile.Work = &work
	return work, true, nil
}
func (s *profileWorkerStore) FinishEnvironmentPreparation(_ context.Context, p environment.Profile, w environment.PreparationWork, f *Failure, now time.Time) (bool, error) {
	if s.profile.Work == nil || s.profile.Work.Fence != w.Fence {
		return false, nil
	}
	s.profile.Work.Phase = "idle"
	s.profile.Work.UpdatedAt = now
	if f != nil {
		s.profile.Work.Phase = "failed"
		s.profile.Status = "failed"
		s.profile.Failure = f.Message
		s.preparationFailures = append(s.preparationFailures, *f)
		if f.Class == FailureInfrastructure && w.Attempts < ArtifactMaxAttempts && now.Add(5*time.Second).Before(w.Deadline) {
			s.profile.Work.Phase = "retry_wait"
			s.profile.Status = "preparing"
		}
	}
	return true, nil
}

type fixedMiseInput struct{}

func (fixedMiseInput) Registry(context.Context) ([]MiseRegistryEntry, error) { return nil, nil }
func (fixedMiseInput) Versions(context.Context, MiseRegistryEntry) (MiseVersionSnapshot, error) {
	return MiseVersionSnapshot{}, nil
}
func (fixedMiseInput) FreezeInput(context.Context, []environment.Tool, string) (MiseFrozenInput, error) {
	return MiseFrozenInput{Config: []byte("[tools]\n"), Lock: []byte("lock")}, nil
}

type failingMiseInput struct {
	fixedMiseInput
	err error
}

func (m failingMiseInput) FreezeInput(context.Context, []environment.Tool, string) (MiseFrozenInput, error) {
	return MiseFrozenInput{}, m.err
}

type countingProfileClaimStore struct {
	*profileWorkerStore
	refuse bool
	claims int
}

func (s *countingProfileClaimStore) ClaimEnvironmentPreparation(ctx context.Context, p environment.Profile, stage, target, owner string, now time.Time) (environment.PreparationWork, bool, error) {
	s.claims++
	if s.refuse {
		return environment.PreparationWork{}, false, nil
	}
	return s.profileWorkerStore.ClaimEnvironmentPreparation(ctx, p, stage, target, owner, now)
}

type observedFreezer struct {
	failingMiseInput
	calls int
}

func (m *observedFreezer) FreezeInput(ctx context.Context, tools []environment.Tool, platform string) (MiseFrozenInput, error) {
	m.calls++
	return m.failingMiseInput.FreezeInput(ctx, tools, platform)
}

func TestParkedProfileSkipsFreezingSlotUntilRetryOrNewTarget(t *testing.T) {
	for _, tc := range []struct {
		name, phase string
		retryFence  int64
		newVersion  bool
		newBase     bool
		wantCalls   int
	}{
		{name: "failed awaits retry", phase: "failed"},
		{name: "stale retry fence", phase: "failed", retryFence: 2},
		{name: "idle ignores retry", phase: "idle", retryFence: 1},
		{name: "matching retry", phase: "failed", retryFence: 1, wantCalls: 1},
		{name: "catalog selected a new version", phase: "failed", newVersion: true, wantCalls: 1},
		{name: "base changed", phase: "failed", newBase: true, wantCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now().UTC()
			queue := &profileArtifactQueue{artifacts: map[string]Artifact{}}
			pool := &runtimePreparationPool{profileArtifactQueue: queue}
			store := &countingProfileClaimStore{profileWorkerStore: &profileWorkerStore{queue: queue, profile: environment.Profile{
				ID: "profile", Revision: 1, Definition: environment.Definition{Tools: []environment.ToolChoice{
					{ID: "python", Selector: environment.Selector{Kind: environment.SelectLatest}},
				}},
			}}}
			freezer := &observedFreezer{failingMiseInput: failingMiseInput{err: &MiseCommandError{Stage: "lock", Backend: "core:python", Kind: miseFailureUnsupported}}}
			worker := &Worker{repository: pool, now: func() time.Time { return now }, config: WorkerConfig{
				Service: ServiceConfig{BaseImage: "old-base", Platform: "linux/arm64"}, Mise: freezer,
			}}
			reconcile := func(version string) error {
				return worker.reconcileEnvironmentProfile(t.Context(), store, store.profile, map[string]ComponentCatalog{
					"tools:python": testComponentCatalog("core:python", version, []MiseVersion{{Version: version}}, now),
				})
			}
			if err := reconcile("3.15.2"); err == nil || store.profile.Work == nil || store.profile.Work.Phase != "failed" {
				t.Fatalf("fixture did not park a failed freeze: work=%+v err=%v", store.profile.Work, err)
			}

			store.profile.Work.Phase = tc.phase
			store.profile.RetryRequested = tc.retryFence != 0
			store.profile.RetryWorkFence = tc.retryFence
			store.refuse = tc.wantCalls == 0
			store.claims, freezer.calls = 0, 0
			pool.requests, pool.releases, pool.stages = 0, 0, nil
			version, passes := "3.15.2", 3
			if tc.newVersion {
				version = "3.15.3"
			}
			if tc.newBase {
				worker.config.Service.BaseImage = "new-base"
			}
			if tc.wantCalls != 0 {
				passes = 1
			}
			for range passes {
				if err := reconcile(version); (err != nil) != (tc.wantCalls != 0) {
					t.Fatalf("unexpected freeze outcome: %v", err)
				}
			}
			if pool.requests != tc.wantCalls || len(pool.stages) != tc.wantCalls || pool.releases != tc.wantCalls ||
				store.claims != tc.wantCalls || freezer.calls != tc.wantCalls {
				t.Fatalf("want %d of each call, got acquires=%d updates=%v releases=%d claims=%d freezes=%d",
					tc.wantCalls, pool.requests, pool.stages, pool.releases, store.claims, freezer.calls)
			}
		})
	}
}

func TestIncompleteGitHubCLILockIsRetriedBeforeArtifactAdmission(t *testing.T) {
	now := time.Now().UTC()
	queue := &profileArtifactQueue{artifacts: map[string]Artifact{}}
	const version = "2.105.0"
	const backend = "aqua:cli/cli"
	choice := environment.ToolChoice{ID: "github-cli", Selector: environment.Selector{Kind: environment.SelectExact, Version: version}}
	store := &profileWorkerStore{queue: queue, profile: environment.Profile{
		ID: "github-cli-profile", Revision: 1, Definition: environment.Definition{Tools: []environment.ToolChoice{choice}},
	}}
	worker := &Worker{repository: queue, config: WorkerConfig{
		Service: ServiceConfig{BaseImage: "sha256:base", Platform: "linux/amd64"},
		Mise:    MiseAdapter{Command: fixtureMiseLockCommand{lock: []byte(incompleteGitHubCLILock)}},
	}, now: func() time.Time { return now }}
	versions := map[string]ComponentCatalog{
		"tools:github-cli": testComponentCatalog(backend, version, []MiseVersion{{Version: version}}, now),
	}

	err := worker.reconcileEnvironmentProfile(t.Context(), store, store.profile, versions)
	if err == nil || store.profile.Desired != nil || len(store.profile.FrozenInput) != 0 || len(queue.artifacts) != 0 {
		t.Fatalf("incomplete lock reached profile or artifact admission: desired=%t frozen_bytes=%d artifacts=%d err=%v",
			store.profile.Desired != nil, len(store.profile.FrozenInput), len(queue.artifacts), err)
	}
	if len(store.preparationFailures) != 1 || store.preparationFailures[0].Class != FailureInfrastructure ||
		store.preparationFailures[0].Stage != "freezing_inputs" || store.profile.Work.Phase != "retry_wait" || len(store.failures) != 0 {
		t.Fatalf("incomplete lock did not use the bounded freeze retry: %+v, profile failures: %v", store.preparationFailures, store.failures)
	}

	now = now.Add(5 * time.Second)
	worker.config.Mise = MiseAdapter{Command: fixtureMiseLockCommand{lock: []byte(completeGitHubCLILock)}}
	if err := worker.reconcileEnvironmentProfile(t.Context(), store, store.profile, versions); err != nil || store.profile.Desired == nil ||
		len(queue.artifacts) != 1 {
		t.Fatalf("retry did not admit the completed freeze: desired=%t artifacts=%d err=%v", store.profile.Desired != nil, len(queue.artifacts), err)
	}
	a := queue.artifacts[store.profile.Desired.WorkspaceBuildKey]
	var input MiseFrozenInput
	if err := json.Unmarshal(a.BuildInput, &input); err != nil || string(input.Lock) != completeGitHubCLILock ||
		a.BuildInputDigest != sha256Hex(a.BuildInput) {
		t.Fatalf("retry stored the wrong frozen bytes: lock_bytes=%d err=%v", len(input.Lock), err)
	}
}

func TestLatestAndExactProfilesReuseWorkspaceBytesButKeepPolicy(t *testing.T) {
	ctx := context.Background()
	queue := &profileArtifactQueue{artifacts: map[string]Artifact{}}
	worker := &Worker{repository: queue, config: WorkerConfig{Service: ServiceConfig{BaseImage: "sha256:base", Platform: "linux/amd64"}, Mise: fixedMiseInput{}, MaxQueued: 8}, now: time.Now}
	versions := map[string]ComponentCatalog{"tools:go": testComponentCatalog("core:go", "1.19.13", []MiseVersion{{Version: "1.19.13"}, {Version: "1.16"}}, time.Now())}
	choice := environment.ToolChoice{ID: "go", Selector: environment.Selector{Kind: environment.SelectLatest}}
	latest := &profileWorkerStore{profile: environment.Profile{ID: "latest-profile", Revision: 1, Definition: environment.Definition{Tools: []environment.ToolChoice{choice}}}, queue: queue}
	if err := worker.reconcileEnvironmentProfile(ctx, latest, latest.profile, versions); err != nil || latest.profile.Desired == nil {
		t.Fatalf("latest resolve: %+v, %v", latest.profile, err)
	}
	first := *latest.profile.Desired
	frozenBeforeRelease, err := json.Marshal(queue.artifacts[first.WorkspaceBuildKey])
	if err != nil {
		t.Fatal(err)
	}
	choice.Selector = environment.Selector{Kind: environment.SelectExact, Version: "1.19.13"}
	exact := &profileWorkerStore{profile: environment.Profile{ID: "exact-profile", Revision: 1, Definition: environment.Definition{Tools: []environment.ToolChoice{choice}}}, queue: queue}
	if err := worker.reconcileEnvironmentProfile(ctx, exact, exact.profile, versions); err != nil || exact.profile.Desired == nil {
		t.Fatalf("exact resolve: %+v, %v", exact.profile, err)
	}
	if first.WorkspaceBuildKey != exact.profile.Desired.WorkspaceBuildKey || len(queue.artifacts) != 1 {
		t.Fatalf("same bytes created distinct images: latest=%s exact=%s artifacts=%d", first.WorkspaceBuildKey, exact.profile.Desired.WorkspaceBuildKey, len(queue.artifacts))
	}
	versions["tools:go"] = testComponentCatalog("core:go", "1.20.0", []MiseVersion{{Version: "1.20.0"}, {Version: "1.19.13"}}, time.Now())
	if err := worker.reconcileEnvironmentProfile(ctx, latest, latest.profile, versions); err != nil {
		t.Fatal(err)
	}
	if err := worker.reconcileEnvironmentProfile(ctx, exact, exact.profile, versions); err != nil {
		t.Fatal(err)
	}
	if latest.profile.Desired.Tools[0].Version != "1.20.0" || latest.profile.Desired.WorkspaceBuildKey == first.WorkspaceBuildKey || exact.profile.Desired.WorkspaceBuildKey != first.WorkspaceBuildKey || len(queue.artifacts) != 2 {
		t.Fatalf("Latest/Exact drift: latest=%+v exact=%+v", latest.profile.Desired, exact.profile.Desired)
	}
	// Catalog advancement cannot rewrite an accepted operation's frozen input.
	// A later operation selects the new release; both remain independently buildable.
	frozenAfterRelease, err := json.Marshal(queue.artifacts[first.WorkspaceBuildKey])
	if err != nil || string(frozenBeforeRelease) != string(frozenAfterRelease) {
		t.Fatalf("release appearing after freeze rewrote accepted work: %v", err)
	}
	versions["tools:go"] = ComponentCatalog{Refresh: CatalogRefresh{Phase: CatalogFailed}}
	if err := worker.reconcileEnvironmentProfile(ctx, latest, latest.profile, versions); err != nil || latest.profile.Status != "failed" || len(latest.failures) != 1 {
		t.Fatalf("unavailable newer Latest retained Ready: %+v, %v", latest.profile, err)
	}
}

func TestLocalMiseFreezeFailureIsTerminalAndAvailableForExplicitRetry(t *testing.T) {
	now := time.Now().UTC()
	queue := &profileArtifactQueue{artifacts: map[string]Artifact{}}
	store := &profileWorkerStore{profile: environment.Profile{ID: "python-profile", Revision: 1, Status: "preparing", Definition: environment.Definition{Tools: []environment.ToolChoice{{ID: "python", Selector: environment.Selector{Kind: environment.SelectExact, Version: "3.13.0"}}}}}, queue: queue}
	commandErr := &MiseCommandError{Stage: "lock", Backend: "core:python", Kind: miseFailureLaunch, Dependency: "python-build", Err: errors.New("permission denied")}
	worker := &Worker{repository: queue, config: WorkerConfig{Service: ServiceConfig{BaseImage: "sha256:base", Platform: "linux/amd64"}, Mise: failingMiseInput{err: commandErr}, MaxQueued: 8}, now: func() time.Time { return now }}
	versions := map[string]ComponentCatalog{"tools:python": testComponentCatalog("core:python", "3.13.0", []MiseVersion{{Version: "3.13.0"}}, now)}
	err := worker.reconcileEnvironmentProfile(t.Context(), store, store.profile, versions)
	var classified *ClassifiedError
	if !errors.As(err, &classified) || classified.Class != FailureConfiguration || classified.Code != "executor_unavailable" || store.profile.Status != "failed" || len(store.preparationFailures) != 1 || store.preparationFailures[0].Class != FailureConfiguration {
		t.Fatalf("local mise executor failure retried as infrastructure: profile=%+v failures=%+v err=%v", store.profile, store.preparationFailures, err)
	}
	if len(queue.artifacts) != 0 {
		t.Fatalf("unfrozen profile created an artifact: %+v", queue.artifacts)
	}
	profile := ProjectProfilePreparation(store.profile, nil, map[string]ComponentCatalog{"tools:python": versions["tools:python"]}, WorkerState{}, now.Add(ArtifactRetryCooldown))
	if profile.Preparation.State != "failed" || !profile.Preparation.CanRetry {
		t.Fatalf("terminal local executor failure did not remain available for explicit retry after cooldown: %+v", profile.Preparation)
	}
}

func TestUnsupportedPythonArtifactIsTerminalForThatProfile(t *testing.T) {
	now := time.Now().UTC()
	queue := &profileArtifactQueue{artifacts: map[string]Artifact{}}
	selection := environment.ToolChoice{ID: "python", Selector: environment.Selector{Kind: environment.SelectExact, Version: "3.13.0"}}
	store := &profileWorkerStore{profile: environment.Profile{ID: "python-profile", Revision: 1, Status: "preparing", Definition: environment.Definition{Tools: []environment.ToolChoice{selection}}}, queue: queue}
	commandErr := &MiseCommandError{Stage: "lock", Backend: "core:python", Kind: miseFailureUnsupported, Version: "3.13.0", TargetPlatform: "linux/amd64"}
	worker := &Worker{repository: queue, config: WorkerConfig{Service: ServiceConfig{BaseImage: "sha256:base", Platform: "linux/amd64"}, Mise: failingMiseInput{err: commandErr}, MaxQueued: 8}, now: func() time.Time { return now }}
	versions := map[string]ComponentCatalog{"tools:python": testComponentCatalog("core:python", "3.13.0", []MiseVersion{{Version: "3.13.0"}}, now)}
	err := worker.reconcileEnvironmentProfile(t.Context(), store, store.profile, versions)
	var classified *ClassifiedError
	if !errors.As(err, &classified) || classified.Class != FailureConfiguration || classified.Code != "tool_version_unsupported" || classified.Message != "The selected Python version is not available for this workspace platform." {
		t.Fatalf("unsupported Python build was not classified as a selection problem: %+v, %v", classified, err)
	}
	if store.profile.Status != "failed" || len(store.preparationFailures) != 1 || store.preparationFailures[0].Class != FailureConfiguration || len(queue.artifacts) != 0 {
		t.Fatalf("unsupported Python selection retried or created an artifact: profile=%+v failures=%+v artifacts=%+v", store.profile, store.preparationFailures, queue.artifacts)
	}
}

func TestExistingExactProfileGetsNewBuildContractWithoutChangingFrozenBindings(t *testing.T) {
	ctx := context.Background()
	queue := &profileArtifactQueue{artifacts: map[string]Artifact{}}
	worker := &Worker{repository: queue, config: WorkerConfig{Service: ServiceConfig{BaseImage: "sha256:base", Platform: "linux/amd64"}, Mise: fixedMiseInput{}, MaxQueued: 8}, now: time.Now}
	versions := map[string]ComponentCatalog{"tools:go": testComponentCatalog("core:go", "1.19.13", []MiseVersion{{Version: "1.19.13"}}, time.Now())}
	store := &profileWorkerStore{profile: environment.Profile{ID: "existing-go", Revision: 7, Definition: environment.Definition{Tools: []environment.ToolChoice{{ID: "go", Selector: environment.Selector{Kind: environment.SelectExact, Version: "1.19.13"}}}}}, queue: queue}
	if err := worker.reconcileEnvironmentProfile(ctx, store, store.profile, versions); err != nil {
		t.Fatal(err)
	}
	old := *store.profile.Desired
	old.BuildContract = "previous-workspace-contract"
	old.WorkspaceBuildKey, old.EnvironmentFingerprint, _ = old.Identity()
	// The stored freeze target was computed before the input digest was known.
	oldTarget := old
	oldTarget.BuildInputDigest = ""
	target, _, err := oldTarget.Identity()
	if err != nil {
		t.Fatal(err)
	}
	store.profile.Work.Target = target
	store.profile.Desired = &old
	store.profile.Ready = &old
	store.profile.Status = "ready"
	frozen := old
	if err := worker.reconcileEnvironmentProfile(ctx, store, store.profile, versions); err != nil {
		t.Fatal(err)
	}
	if store.profile.ID != "existing-go" || store.profile.Revision != 7 || store.profile.Desired.BuildContract != WorkspaceBuildContract() || store.profile.Desired.WorkspaceBuildKey == old.WorkspaceBuildKey || store.profile.Desired.Tools[0].Version != "1.19.13" || store.profile.Status != "preparing" {
		t.Fatalf("existing Exact profile did not refresh: %+v", store.profile)
	}
	if store.profile.Ready.WorkspaceBuildKey != frozen.WorkspaceBuildKey || frozen.BuildContract != "previous-workspace-contract" {
		t.Fatal("previous frozen binding mutated")
	}
}

type evictionRetryStore struct {
	environmentProfileWorkerRepository
	artifact  Artifact
	scheduled int
	failed    int
}

func (s *evictionRetryStore) Artifact(context.Context, string) (Artifact, error) {
	return s.artifact, nil
}
func (s *evictionRetryStore) MarkEnvironmentRetryScheduledCAS(context.Context, string, int64, int64, string, time.Time) (bool, error) {
	s.scheduled++
	return true, nil
}
func (s *evictionRetryStore) FailEnvironmentResolutionCAS(context.Context, environment.Profile, string, time.Time) (bool, error) {
	s.failed++
	return true, nil
}

type evictionRetryQueue struct {
	workerRepositoryStub
	retries []string
	err     error
}

func (q *evictionRetryQueue) RetryArtifact(_ context.Context, key string, generation int64, operationID string, _ int) (Artifact, error) {
	q.retries = append(q.retries, fmt.Sprintf("%s:%d:%s", key, generation, operationID))
	return Artifact{}, q.err
}

// TestProfileRetryReopensAnUnfinishedRemoval gives a profile whose Desired
// names an artifact stuck in removing with a blocked cleanup. The profile's
// Retry of that generation must reach the store's Retry, which reopens the
// cleanup of the same attempt, and is then consumed. Without a Retry, or with
// a Retry of another generation, nothing reopens it and the profile is not
// marked failed.
func TestProfileRetryReopensAnUnfinishedRemoval(t *testing.T) {
	resolution := environment.Resolution{WorkspaceBuildKey: "workspace-key", EnvironmentFingerprint: "fingerprint"}
	attempt := &MaterializationAttempt{ID: "attempt", Locator: "pandbox-artifact:attempt", EngineID: "engine-a"}
	removing := Artifact{Kind: ArtifactWorkspaceEnvironment, BuildKey: resolution.WorkspaceBuildKey, Environment: &resolution, Status: ArtifactFailed, Generation: 4, CleanupBlocked: true, Attempt: attempt,
		Eviction: &ArtifactEviction{Phase: EvictionRemoving, Reason: "unreferenced", Generation: 4, AttemptID: attempt.ID}}
	profile := environment.Profile{ID: "profile", Revision: 2, RetrySequence: 3}
	for name, c := range map[string]struct {
		retry      bool
		generation int64
		want       []string
		scheduled  int
	}{
		"retry":            {retry: true, generation: 4, want: []string{"workspace-key:4:environment-retry:profile:2:3"}, scheduled: 1},
		"no_retry":         {},
		"other_generation": {retry: true, generation: 3, scheduled: 1},
	} {
		t.Run(name, func(t *testing.T) {
			store := &evictionRetryStore{artifact: removing}
			queue := &evictionRetryQueue{}
			worker, err := NewWorker(queue, []ReleaseProvider{providerStub{}}, builderStub{}, WorkerConfig{})
			if err != nil {
				t.Fatal(err)
			}
			p := profile
			p.RetryRequested, p.RetryFingerprint, p.RetryArtifactGeneration = c.retry, resolution.EnvironmentFingerprint, c.generation
			if err := worker.publishEnvironmentProfile(t.Context(), store, p, resolution, nil); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(queue.retries, c.want) || store.scheduled != c.scheduled || store.failed != 0 {
				t.Fatalf("retries=%v scheduled=%d failed=%d, want retries=%v scheduled=%d", queue.retries, store.scheduled, store.failed, c.want, c.scheduled)
			}
		})
	}
	// A Retry that meets a cleanup still pending, or the cooldown, stays
	// pending for a later pass instead of being consumed.
	store := &evictionRetryStore{artifact: removing}
	queue := &evictionRetryQueue{err: ErrRetryConflict}
	worker, err := NewWorker(queue, []ReleaseProvider{providerStub{}}, builderStub{}, WorkerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	p := profile
	p.RetryRequested, p.RetryFingerprint, p.RetryArtifactGeneration = true, resolution.EnvironmentFingerprint, 4
	if err := worker.publishEnvironmentProfile(t.Context(), store, p, resolution, nil); err != nil || len(queue.retries) != 1 || store.scheduled != 0 {
		t.Fatalf("conflict: err=%v retries=%v scheduled=%d", err, queue.retries, store.scheduled)
	}
}
