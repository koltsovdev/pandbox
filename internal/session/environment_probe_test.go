package session

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/projectsetup"
	"github.com/koltsovdev/pandbox/internal/repositories"
)

func TestCreateEnvironmentProbeWaitsForWorkReadiness(t *testing.T) {
	profile := environment.Profile{ID: "profile", Revision: 1}
	request := CreateRequest{
		OwnerID: EnvironmentProbeOwner, IdempotencyKey: "probe-key", ProfileID: profile.ID, ProfileRevision: profile.Revision,
		Capabilities: []string{repositories.SourceGitHub, repositories.SourceGitLab}, ExcludeFromRecentRepositories: true,
	}
	fingerprint, err := createRequestFingerprint(request)
	if err != nil {
		t.Fatal(err)
	}
	record := Record{ID: "probe", OwnerID: request.OwnerID, RequestFingerprint: fingerprint,
		Status: StateReady, RuntimeReachable: true, Lifecycle: completedTestLifecycle("probe")}
	record.Lifecycle.Provision.Spec.Preparation.ResultConfirmed = true
	record.Lifecycle.ProjectPreparation = &projectsetup.Preparation{State: "not_configured"}
	for _, tc := range []struct {
		name      string
		cancel    bool
		ready     bool
		wantError error
	}{
		{name: "project context becomes available", ready: true},
		{name: "canceled before project context becomes available", cancel: true, wantError: context.Canceled},
		{name: "canceled during a work-ready read", cancel: true, ready: true, wantError: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, deadline := context.WithTimeout(t.Context(), 2*time.Second)
			defer deadline()
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			repo := &probeReadinessRepo{ready: tc.ready, sessionRepo: &sessionRepo{
				records: map[string]Record{record.ID: record}, byKey: map[string]string{request.IdempotencyKey: record.ID},
			}}
			if tc.cancel {
				repo.cancel = cancel
			}
			service, err := NewService(repo, &fakeRuntime{}, passProvisioner{}, fixedImages("fixture"))
			if err != nil {
				t.Fatal(err)
			}
			defer service.controller.Close()
			got, err := service.CreateEnvironmentProbe(ctx, profile, environment.Resolution{}, request.IdempotencyKey)
			if !errors.Is(err, tc.wantError) || got.ID != record.ID || got.IsReadyForWork() != tc.ready {
				t.Fatalf("probe returned on read %d with id=%s, status=%s, work-ready=%t: %v",
					repo.reads, got.ID, got.Status, got.IsReadyForWork(), err)
			}
		})
	}
}

type probeReadinessRepo struct {
	*sessionRepo
	reads  int
	ready  bool
	cancel context.CancelFunc
}

func (r *probeReadinessRepo) SessionByID(ctx context.Context, id string) (Record, error) {
	record, err := r.sessionRepo.SessionByID(ctx, id)
	r.reads++
	if err == nil && r.reads > 1 {
		if r.ready {
			record.Lifecycle = record.Lifecycle.Clone()
			record.Lifecycle.ProjectPreparation.FeatureAvailable = true
			record.Lifecycle.ProjectPreparation.ContextConfirmed = true
		}
		if r.cancel != nil {
			r.cancel()
		}
	}
	return record, err
}

func TestEnvironmentProbeDeleteConfirmsStoredAdmission(t *testing.T) {
	for _, tc := range []struct {
		name               string
		unpersistedSuccess bool
		requests           int
	}{
		{name: "pending without a cursor", requests: 3},
		{name: "success without a cursor", unpersistedSuccess: true, requests: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now().UTC()
			record := Record{ID: "probe", OwnerID: EnvironmentProbeOwner, Status: StateReady, Lifecycle: completedTestLifecycle("probe")}
			if !tc.unpersistedSuccess {
				record.Lifecycle.PendingDelete = &DeleteIntent{OperationID: "unforced-delete", RequestedAt: now}
			}
			repo := &probeDeleteRaceRepo{sessionRepo: &sessionRepo{records: map[string]Record{record.ID: record},
				byKey: map[string]string{"probe-key": record.ID}}, unpersistedSuccess: tc.unpersistedSuccess}
			service, err := NewService(repo, &fakeRuntime{}, passProvisioner{}, fixedImages("fixture"))
			if err != nil {
				t.Fatal(err)
			}
			defer service.controller.Close()

			if err := service.DeleteEnvironmentProbe(t.Context(), "probe-key"); err != nil {
				t.Fatal(err)
			}
			stored, err := repo.SessionByID(t.Context(), record.ID)
			if err != nil || repo.requests != tc.requests || !probeDeletionAccepted(stored) {
				t.Fatalf("force delete was not recorded: requests=%d stored=%+v error=%v", repo.requests, stored.Lifecycle, err)
			}
		})
	}
}

type probeDeleteRaceRepo struct {
	*sessionRepo
	requests           int
	unpersistedSuccess bool
}

func (r *probeDeleteRaceRepo) RequestSessionDeletion(ctx context.Context, id, operation string, force bool, now time.Time) (LifecycleWriteOutcome, error) {
	r.requests++
	if r.unpersistedSuccess {
		if r.requests == 1 {
			return LifecycleApplied, nil
		}
		return r.sessionRepo.RequestSessionDeletion(ctx, id, operation, force, now)
	}
	switch r.requests {
	case 1:
		return LifecycleConflict, nil // The first conflict observes the non-force intent.
	case 2:
		r.mu.Lock()
		record := r.records[id]
		record.Lifecycle.PendingDelete = nil
		record.Lifecycle.NextAttemptAt = nil
		r.records[id] = record
		r.mu.Unlock()
		return LifecycleConflict, nil // The intent was rejected before force could upgrade it.
	default:
		return r.sessionRepo.RequestSessionDeletion(ctx, id, operation, force, now)
	}
}

func TestStartupPrioritizesDeleteOverAbandonedEnvironmentProbeProvisioning(t *testing.T) {
	now := time.Now().UTC()
	previous := EnvironmentProbeScope{InstallationID: "installation", Generation: 1}
	key, err := previous.NewKey()
	if err != nil {
		t.Fatal(err)
	}
	id := strings.Repeat("a", 24)
	lifecycle := NewLifecycle(id, now)
	lifecycle.OwnerGeneration = previous.Generation
	lifecycle.Provision.Step = StepEnsureWorkspace
	lifecycle.Provision.Spec.BaseImage = "candidate"
	record := Record{ID: id, OwnerID: EnvironmentProbeOwner, IdempotencyKey: key, Status: StateProvisioning, Lifecycle: lifecycle}
	repo := &sessionRepo{records: map[string]Record{id: record}, byKey: map[string]string{key: id}}
	setTestReadyProfile(repo)
	release := repo.profile.Ready.ReleaseID()
	runtime := &fakeRuntime{repository: repo}
	service, err := NewService(repo, runtime, passProvisioner{}, fixedImages("fixture"))
	if err != nil {
		t.Fatal(err)
	}
	controller := service.controller
	controller.generation = 2
	controller.SetEnvironmentProbeScope(EnvironmentProbeScope{InstallationID: previous.InstallationID, Generation: controller.generation})
	controller.Start()
	defer controller.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := service.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	finished, ok, err := controller.Wait(ctx, id, func(r Record) bool { return r.Status == StateDeleted })
	controller.Close()
	if err != nil || !ok || finished.Lifecycle.LastDeleteResult == nil || finished.Lifecycle.LastDeleteResult.Outcome != "deleted" {
		t.Fatalf("startup did not use the regular close cursor: %+v, %t, %v", finished.Lifecycle, ok, err)
	}
	if runtime.creates != 0 || repo.profile.Ready.ReleaseID() != release {
		t.Fatalf("startup resumed confirmation: create calls=%d, Ready release=%s", runtime.creates, repo.profile.Ready.ReleaseID())
	}
}

func TestEnvironmentProbeStartupIdentity(t *testing.T) {
	old := EnvironmentProbeScope{InstallationID: "installation", Generation: 1}
	current := EnvironmentProbeScope{InstallationID: "installation", Generation: 2}
	foreign := EnvironmentProbeScope{InstallationID: "another-installation", Generation: 1}
	id := strings.Repeat("a", 24)
	for _, test := range []struct {
		scope EnvironmentProbeScope
		owner string
		id    string
		want  bool
	}{
		{old, EnvironmentProbeOwner, id, true},
		{current, EnvironmentProbeOwner, id, false},
		{foreign, EnvironmentProbeOwner, id, false},
		{old, "owner", id, false},
		{old, EnvironmentProbeOwner, strings.Repeat("b", 24), false},
	} {
		key, err := test.scope.NewKey()
		if err != nil {
			t.Fatal(err)
		}
		record := Record{ID: test.id, OwnerID: test.owner, IdempotencyKey: key, Lifecycle: NewLifecycle(id, time.Now())}
		if got := current.orphaned(record); got != test.want {
			t.Fatalf("startup identity %+v: %t, want %t", test, got, test.want)
		}
	}
}

func TestEnvironmentProbeDeletionFinishesAfterAutomaticCleanup(t *testing.T) {
	for _, tc := range []struct {
		name    string
		state   State
		restart bool
		cleanup bool
	}{
		{name: "live probe with automatic cursor", state: StateFailed, cleanup: true},
		{name: "startup with automatic cursor", state: StateFailed, restart: true, cleanup: true},
		{name: "startup after automatic cleanup cleared its cursor", state: StateFailed, restart: true},
		{name: "startup with ready probe", state: StateReady, restart: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now().UTC()
			prior := EnvironmentProbeScope{InstallationID: "installation", Generation: 1}
			key, err := prior.NewKey()
			if err != nil {
				t.Fatal(err)
			}
			id := strings.Repeat("b", 24)
			record := Record{ID: id, OwnerID: EnvironmentProbeOwner, IdempotencyKey: key, Status: tc.state,
				Lifecycle: completedTestLifecycle(id)}
			record.Lifecycle.OwnerGeneration = prior.Generation
			record.Lifecycle.NextAttemptAt = nil
			if tc.cleanup {
				record.ContainerID = "workspace-already-removed"
				record.CleanupPending = true
				record.Lifecycle.Provision.Step = StepFailed
				record.Lifecycle.Delete = &DeleteLifecycle{OperationID: record.Lifecycle.Provision.OperationID,
					Step: StepConfirmDeleted, Force: true, ServiceCleanupPhase: "done"}
			}
			base := &sessionRepo{records: map[string]Record{id: record}, byKey: map[string]string{key: id}}
			repo := &probeSessionInventory{base}
			if due, err := repo.ListDueSessionIDs(t.Context(), now, LifecycleCursor{}, 16); err != nil || len(due) != 0 {
				t.Fatalf("unscheduled probe appeared in due scan: %+v %v", due, err)
			}
			setTestReadyProfile(base)
			release := base.profile.Ready.ReleaseID()
			runtime := &fakeRuntime{repository: base}
			service, err := NewService(repo, runtime, passProvisioner{}, fixedImages("fixture"))
			if err != nil {
				t.Fatal(err)
			}
			controller := service.controller
			defer controller.Close()
			if active, err := service.ReconcileEnvironmentProbeCleanup(t.Context(), EnvironmentProbeScope{}); err != nil || !active {
				t.Fatalf("prior probe was missing from active inventory: %t %v", active, err)
			}
			if tc.restart {
				controller.generation++
				controller.SetEnvironmentProbeScope(EnvironmentProbeScope{InstallationID: prior.InstallationID, Generation: controller.generation})
			} else if err := service.DeleteEnvironmentProbe(t.Context(), key); err != nil {
				t.Fatal(err)
			}
			controller.Start()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if tc.restart {
				if err := service.Reconcile(ctx); err != nil {
					t.Fatal(err)
				}
			}
			finished, ok, err := controller.Wait(ctx, id, func(r Record) bool { return r.Status == StateDeleted })
			controller.Close()
			if err != nil || !ok || finished.CleanupPending || finished.Lifecycle.LastDeleteResult == nil {
				t.Fatalf("probe did not reach its deleted tombstone: status=%s cleanup=%t cursor=%+v error=%v",
					finished.Status, finished.CleanupPending, finished.Lifecycle.Delete, err)
			}
			if tc.cleanup && (finished.Lifecycle.LastDeleteResult.OperationID != record.Lifecycle.Provision.OperationID || runtime.deletes != 0) {
				t.Fatalf("explicit delete replaced the automatic cursor: result=%+v removals=%d", finished.Lifecycle.LastDeleteResult, runtime.deletes)
			}
			if active, err := service.ReconcileEnvironmentProbeCleanup(t.Context(), EnvironmentProbeScope{}); err != nil || active {
				t.Fatalf("deleted probe blocked the next one: %t %v", active, err)
			}
			if runtime.creates != 0 || base.profile.Ready.ReleaseID() != release {
				t.Fatalf("cleanup resumed the old confirmation: creates=%d Ready=%s", runtime.creates, base.profile.Ready.ReleaseID())
			}
		})
	}
}

type probeSessionInventory struct{ *sessionRepo }

func (r *probeSessionInventory) ListSessions(ctx context.Context, owner string) ([]Record, error) {
	sessions, err := r.ListRecoverableSessions(ctx)
	var owned []Record
	for _, record := range sessions {
		if record.OwnerID == owner {
			owned = append(owned, record)
		}
	}
	return owned, err
}
