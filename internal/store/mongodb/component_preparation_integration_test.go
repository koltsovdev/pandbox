//go:build integration

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/tools"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestComponentCatalogProviderFailureLifecycle(t *testing.T) {
	s, ctx, uri := catalogIntegrationStore(t)
	var calls atomic.Int64
	denied := atomic.Bool{}
	denied.Store(true)
	tag := func(version string) map[string]any {
		return map[string]any{"name": version, "digest": "sha256:" + strings.Repeat("a", 64), "images": []map[string]string{{"os": "linux", "architecture": "amd64", "digest": "sha256:" + strings.Repeat("b", 64)}}}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		switch {
		case strings.HasSuffix(r.URL.Path, "/latest"):
			json.NewEncoder(w).Encode(tag("latest"))
		case strings.HasSuffix(r.URL.Path, "/8.0.4"):
			json.NewEncoder(w).Encode(tag("8.0.4"))
		case r.URL.Query().Get("page") == "2":
			if denied.Load() {
				http.Error(w, "permission denied", 403)
			} else {
				json.NewEncoder(w).Encode(map[string]any{"results": []any{}, "next": nil})
			}
		default:
			json.NewEncoder(w).Encode(map[string]any{"results": []any{tag("8.0.4")}, "next": "?page=2"})
		}
	}))
	defer server.Close()
	cfg := tools.ServiceConfig{BaseImage: "base", Platform: "linux/amd64"}
	key := cfg.ComponentKey("services", "mongo")
	now := time.Now().UTC().Truncate(time.Millisecond)
	managerA, _ := tools.NewCatalogService(s, cfg)
	second, err := Open(ctx, uri)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close(context.Background())
	managerB, _ := tools.NewCatalogService(second, cfg)
	for range 10 {
		for _, manager := range []*tools.Service{managerA, managerB} {
			read, err := manager.SearchComponentVersions(ctx, "services", "mongo", "", 1, 20)
			if err != nil || read.LatestVersion != nil {
				t.Fatalf("cold read=%+v,%v", read, err)
			}
		}
	}
	if calls.Load() != 0 {
		t.Fatal("cold GET performed provider I/O")
	}
	if _, err := managerA.RequestComponentVersions(ctx, "services", "mongo", tools.CatalogRequest{Action: "ensure"}); err != nil {
		t.Fatal(err)
	}
	adapter := tools.ServiceImageResolver{Endpoint: server.URL}
	execute := func(store *Store, at time.Time) {
		t.Helper()
		claim := claimCatalog(t, store, ctx, key, "worker", at)
		chunk, err := adapter.DiscoverComponentChunk(ctx, claim, at)
		if err != nil {
			var typed *tools.ProviderError
			if !errors.As(err, &typed) {
				t.Fatal(err)
			}
			chunk.Failure = &typed.Failure
		}
		if ok, err := store.PublishComponentCatalogChunk(ctx, claim, chunk, at); err != nil || !ok {
			t.Fatalf("worker publish=%v,%v", ok, err)
		}
	}
	execute(s, now)
	execute(s, now)
	baselineCalls := calls.Load()
	state := readCatalog(t, s, ctx, key)
	if state.Refresh.Phase != tools.CatalogFailed || state.Latest == nil || len(state.Releases) != 1 || state.Refresh.Failure.HTTPStatus != 403 {
		t.Fatalf("failure state=%+v", state)
	}
	for range 20 {
		for _, manager := range []*tools.Service{managerA, managerB} {
			read, err := manager.SearchComponentVersions(ctx, "services", "mongo", "Mongo 8", 1, 20)
			if err != nil || len(read.Versions) != 1 || read.Total != nil || !read.Fresh || read.Refresh.Failure.Code != "upstream_denied" {
				t.Fatalf("saved read=%+v,%v", read, err)
			}
			if _, err := manager.RequestComponentVersions(ctx, "services", "mongo", tools.CatalogRequest{Action: "ensure"}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if calls.Load() != baselineCalls {
		t.Fatalf("reads/ensures restarted HTTP scan: %d -> %d", baselineCalls, calls.Load())
	}
	if state.Refresh.NextAttemptAt != nil {
		t.Fatalf("permanent 403 retained an automatic retry deadline: %+v", state.Refresh)
	}
	denied.Store(false)
	if state.Refresh.RetryAt() == nil {
		t.Fatal("permanent failure lost explicit Retry cooldown")
	}
	retryAt := *state.Refresh.RetryAt()
	requestCatalog(t, second, ctx, key, tools.CatalogRequest{Action: "retry", ExpectedGeneration: state.Refresh.Generation}, retryAt)
	execute(second, retryAt)
	recovered := readCatalog(t, second, ctx, key)
	if !recovered.Complete || recovered.Refresh.Phase != tools.CatalogIdle || recovered.Latest.Release.Version != "8.0.4" {
		t.Fatalf("recovery=%+v", recovered)
	}
	t.Logf("component-provider-http-lifecycle: PASS; two managers, 20 cold GET=0 HTTP; 40 saved GET+40 ensure=0 extra HTTP; page2 recovery total HTTP=%d", calls.Load())
}

func TestComponentCatalogFairSourceScheduling(t *testing.T) {
	s, ctx, _ := catalogIntegrationStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	a := tools.ServiceConfig{}.ComponentKey("services", "mongo")
	b := tools.ServiceConfig{}.ComponentKey("services", "redis")
	requestCatalog(t, s, ctx, a, tools.CatalogRequest{Action: "ensure"}, now)
	first := claimCatalog(t, s, ctx, a, "worker", now)
	requestCatalog(t, s, ctx, b, tools.CatalogRequest{Action: "ensure"}, now.Add(time.Millisecond))
	if ok, err := s.PublishComponentCatalogChunk(ctx, first, tools.CatalogChunk{Continuation: tools.CatalogContinuation{Page: 1}}, now.Add(time.Second)); err != nil || !ok {
		t.Fatal(err)
	}
	// Persist last-served at checkpoint, so a young demand wins the next slot.
	second := claimCatalog(t, s, ctx, b, "worker", now.Add(2*time.Second))
	if second.Key.ID != "redis" {
		t.Fatalf("100-page optional scan starved younger demand: %s", second.Key.ID)
	}
}

func TestComponentCatalogLostAcknowledgements(t *testing.T) {
	s, ctx, _ := catalogIntegrationStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	fail := func(command string) {
		t.Helper()
		err := s.client.Database("admin").RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: bson.M{"times": 1}}, {Key: "data", Value: bson.M{"failCommands": bson.A{command}, "writeConcernError": bson.M{"code": 64, "errmsg": "lost acknowledgement fixture"}}}}).Err()
		if err != nil {
			t.Fatalf("enableTestCommands is required for real lost-ack coverage: %v", err)
		}
	}
	t.Cleanup(func() {
		_ = s.client.Database("admin").RunCommand(context.Background(), bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}).Err()
	})
	key := tools.ServiceConfig{}.ComponentKey("tools", "go")
	fail("insert")
	created := requestCatalog(t, s, ctx, key, tools.CatalogRequest{Action: "ensure"}, now)
	if created.Refresh.Generation != 1 {
		t.Fatal("lost insert acknowledgement duplicated generation")
	}
	claim := claimCatalog(t, s, ctx, key, "worker", now)
	release := tools.ComponentRelease{Version: "1.19.13"}
	fail("update")
	ok, err := s.PublishComponentCatalogChunk(ctx, claim, tools.CatalogChunk{Releases: []tools.ComponentRelease{release}, Continuation: tools.CatalogContinuation{Releases: []tools.ComponentRelease{release}}, Complete: true}, now)
	if err != nil || !ok {
		t.Fatalf("lost publication ack=%v,%v", ok, err)
	}
	if readCatalog(t, s, ctx, key).Revision != 1 {
		t.Fatal("publication replay incremented revision")
	}
	t.Log("component-catalog-lost-ack: PASS; real Mongo writeConcernError after committed insert/update joined original operation")
}

func TestProfilePreparationOwnedStepsAndRetryTargets(t *testing.T) {
	s, ctx, uri := catalogIntegrationStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	p := environment.Profile{ID: "owned-preparation", OwnerID: "owner", Name: "Owned", Revision: 1, Definition: environment.Definition{Tools: []environment.ToolChoice{}, Services: []environment.ServiceChoice{}}, CreatedAt: now, UpdatedAt: now}
	if err := s.CreateEnvironmentProfile(ctx, p); err != nil {
		t.Fatal(err)
	}
	first, ok, err := s.ClaimEnvironmentPreparation(ctx, p, "freezing_inputs", "target", "worker-a", now)
	if err != nil || !ok {
		t.Fatal(err)
	}
	if _, ok, err := s.ClaimEnvironmentPreparation(ctx, p, "freezing_inputs", "target", "worker-b", now); err != nil || ok {
		t.Fatal("two profile step owners")
	}
	recoveredAt := first.LeaseUntil.Add(time.Millisecond)
	recovered, ok, err := s.ClaimEnvironmentPreparation(ctx, p, "freezing_inputs", "target", "worker-b", recoveredAt)
	if err != nil || !ok || recovered.Fence <= first.Fence || recovered.Attempts != 2 || !recovered.Deadline.Equal(first.Deadline) {
		t.Fatalf("recovered=%+v,%v", recovered, err)
	}
	if ok, err := s.FinishEnvironmentPreparation(ctx, p, first, nil, recoveredAt); err != nil || ok {
		t.Fatal("stale step outcome published")
	}
	failure := tools.Failure{Class: tools.FailureConfiguration, Code: "freeze_invalid", Message: "Selected versions could not be frozen."}
	if ok, err := s.FinishEnvironmentPreparation(ctx, p, recovered, &failure, recoveredAt); err != nil || !ok {
		t.Fatal(err)
	}
	at := recoveredAt.Add(tools.ArtifactRetryCooldown + time.Second)
	stored, err := s.EnvironmentProfile(ctx, p.OwnerID, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	projected, err := s.ProjectEnvironmentProfiles(ctx, []environment.Profile{stored}, tools.ServiceConfig{}, at)
	if err != nil || !projected[0].Preparation.CanRetry {
		t.Fatalf("projection=%+v,%v", projected, err)
	}
	token := projected[0].Preparation.Identity
	var group sync.WaitGroup
	gate := make(chan struct{})
	errs := make(chan error, 8)
	for range 8 {
		group.Add(1)
		go func() {
			defer group.Done()
			<-gate
			_, err := s.RequestEnvironmentRetryCAS(ctx, p.OwnerID, p.ID, p.Revision, token, tools.ServiceConfig{}, at)
			errs <- err
		}()
	}
	close(gate)
	group.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	restarted, err := Open(ctx, uri)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close(context.Background())
	accepted, err := restarted.EnvironmentProfile(ctx, p.OwnerID, p.ID)
	if err != nil || accepted.RetrySequence != 1 || accepted.RetryWorkFence != recovered.Fence || accepted.RetryIdentity != token {
		t.Fatalf("retry intent=%+v,%v", accepted, err)
	}
	next, ok, err := restarted.ClaimEnvironmentPreparation(ctx, accepted, "freezing_inputs", "target", "worker-c", at)
	if err != nil || !ok || next.Attempts != 1 || next.Fence <= recovered.Fence {
		t.Fatalf("explicit step retry=%+v,%v", next, err)
	}
	if _, err := restarted.RequestEnvironmentRetryCAS(ctx, p.OwnerID, p.ID, p.Revision, token, tools.ServiceConfig{}, at); !errors.Is(err, environment.ErrProfileConflict) {
		t.Fatalf("stale retry admitted new cycle: %v", err)
	}
	// A previously prepared profile retains an idle work fence. When its
	// Latest authority expires, a catalog Retry must capture only the catalog.
	catalogProfile := environment.Profile{ID: "catalog-after-idle", OwnerID: "owner", Name: "Catalog after idle", Revision: 1, Definition: environment.Definition{Tools: []environment.ToolChoice{{ID: "go", Selector: environment.Selector{Kind: environment.SelectLatest}}}, Services: []environment.ServiceChoice{}}, CreatedAt: now, UpdatedAt: now}
	if err := s.CreateEnvironmentProfile(ctx, catalogProfile); err != nil {
		t.Fatal(err)
	}
	old := environment.Resolution{ResolvedAt: now.Add(-time.Hour), ValidUntil: now.Add(-time.Second), Platform: tools.DefaultPlatform, BaseImage: "base", BuildInputDigest: "old-inputs", Tools: []environment.Tool{{ID: "go", Version: "1.19.13"}}, Services: []environment.Service{}}
	old.WorkspaceBuildKey, old.EnvironmentFingerprint, _ = old.Identity()
	if ok, err := s.SetEnvironmentDesiredCAS(ctx, catalogProfile.ID, 1, old, now); err != nil || !ok {
		t.Fatal(err)
	}
	completed, ok, err := s.ClaimEnvironmentPreparation(ctx, catalogProfile, "freezing_inputs", "old-target", "worker", now)
	if err != nil || !ok {
		t.Fatal(err)
	}
	if ok, err := s.FinishEnvironmentPreparation(ctx, catalogProfile, completed, nil, now); err != nil || !ok {
		t.Fatal(err)
	}
	key := tools.ServiceConfig{}.ComponentKey("tools", "go")
	requestCatalog(t, s, ctx, key, tools.CatalogRequest{Action: "ensure"}, now)
	catalogClaim := claimCatalog(t, s, ctx, key, "worker", now)
	if ok, err := s.FailComponentCatalog(ctx, catalogClaim, tools.CatalogFailure{Code: "upstream_denied", Message: "Saved versions remain available."}, now); err != nil || !ok {
		t.Fatal(err)
	}
	stored, err = s.EnvironmentProfile(ctx, "owner", catalogProfile.ID)
	if err != nil || stored.Work == nil || stored.Work.Phase != "idle" || stored.Work.Fence == 0 {
		t.Fatalf("historical completed work missing: %+v %v", stored.Work, err)
	}
	projected, err = s.ProjectEnvironmentProfiles(ctx, []environment.Profile{stored}, tools.ServiceConfig{}, at)
	if err != nil || !projected[0].Preparation.CanRetry {
		t.Fatalf("catalog projection=%+v %v", projected, err)
	}
	catalogIntent, err := s.RequestEnvironmentRetryCAS(ctx, "owner", catalogProfile.ID, 1, projected[0].Preparation.Identity, tools.ServiceConfig{}, at)
	if err != nil || catalogIntent.RetryWorkFence != 0 || catalogIntent.RetryArtifactGeneration != 0 || catalogIntent.RetryCatalogGenerations["tools:go"] != catalogClaim.Refresh.Generation {
		t.Fatalf("catalog Retry captured historical targets: %+v %v", catalogIntent, err)
	}
	t.Run("sandbox-confirmation-busy", func(t *testing.T) { testSandboxConfirmationBusyBudget(t, s, ctx, now) })
	t.Run("claim-before-retry-admission", func(t *testing.T) { testProfileRetryClaimRace(t, s, ctx, true) })
	t.Run("retry-before-claim-publication", func(t *testing.T) { testProfileRetryClaimRace(t, s, ctx, false) })
	t.Log("profile-preparation-owned-step: PASS; one owner; crash retains budget; stale result rejected; 8 retries admitted one persisted target; old intent cannot reset next cycle")
}

func testSandboxConfirmationBusyBudget(t *testing.T, s *Store, ctx context.Context, now time.Time) {
	for _, tc := range []struct {
		name         string
		changeWorker bool
	}{
		{name: "same-worker"},
		{name: "replacement-worker", changeWorker: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := candidateFixture{store: s, ctx: ctx, now: now, owner: "busy-owner"}
			profile, previous := f.published(t, tc.name)
			at := now.Add(time.Second)
			candidate := publishCandidateRelease(t, ctx, s, profile.ID, profile.Revision, "b", at)
			candidate.ArtifactGeneration = 1
			req := environment.ProbeRequest{Fingerprint: candidate.EnvironmentFingerprint, Artifact: artifact.Ref{
				BuildKey: candidate.WorkspaceBuildKey, LocalImage: candidate.LocalImage, Generation: candidate.ArtifactGeneration,
			}}
			if _, err := s.database.Collection(ToolArtifactsCollection).UpdateOne(ctx, bson.M{"_id": req.Artifact.BuildKey}, bson.M{
				"$set": bson.M{"generation": req.Artifact.Generation},
			}); err != nil {
				t.Fatal(err)
			}

			owner := "worker-a"
			var deadline time.Time
			var fence int64
			claim := func(attempt int64) environment.PreparationWork {
				t.Helper()
				work, ok, err := s.ClaimEnvironmentPreparation(ctx, profile, environment.SandboxConfirmationWorkStage, req.Target(), owner, at)
				if err != nil || !ok || work.Attempts != attempt || work.Claimant != owner || work.Fence <= fence {
					t.Fatalf("claim %d by %s: %+v, accepted=%t err=%v", attempt, owner, work, ok, err)
				}
				if deadline.IsZero() {
					deadline = work.Deadline
				} else if !work.Deadline.Equal(deadline) {
					t.Fatalf("claim changed the original deadline: %v, want %v", work.Deadline, deadline)
				}
				fence = work.Fence
				return work
			}
			wait := func(work environment.PreparationWork, code string, pause time.Duration) {
				t.Helper()
				failure := tools.Failure{Class: tools.FailureInfrastructure, Code: code,
					Stage: environment.StageSandboxConfirmation, Message: "The temporary sandbox is unavailable."}
				if ok, err := s.FinishEnvironmentPreparation(ctx, profile, work, &failure, at); err != nil || !ok {
					t.Fatalf("finish %s: accepted=%t err=%v", code, ok, err)
				}
				stored := f.read(t, profile.ID)
				at = at.Add(pause)
				if stored.Work.Phase != "retry_wait" || stored.Work.Attempts != work.Attempts ||
					stored.Work.ReasonCode != code || stored.Work.NextAttemptAt == nil || !stored.Work.NextAttemptAt.Equal(at) {
					t.Fatalf("wrong retry state for %s: %+v, want next attempt at %v", code, stored.Work, at)
				}
				if admittedRelease(t, ctx, s, f.owner, profile.ID) != previous {
					t.Fatal("retry made the previous Ready release unavailable")
				}
			}

			const busyCode = "sandbox_confirmation_busy"
			const timeoutCode = "sandbox_confirmation_unavailable"
			wait(claim(1), busyCode, 5*time.Second)
			wait(claim(1), timeoutCode, 5*time.Second)
			wait(claim(2), timeoutCode, 10*time.Second)
			for range 4 {
				wait(claim(3), busyCode, 5*time.Second)
				if tc.changeWorker {
					owner = "worker-b"
				}
				if _, ok, err := s.ClaimEnvironmentPreparation(ctx, profile, environment.SandboxConfirmationWorkStage, req.Target(), owner, at.Add(-time.Millisecond)); err != nil || ok {
					t.Fatalf("busy work was claimed before its pause expired: accepted=%t err=%v", ok, err)
				}
			}
			work := claim(3)
			candidate.PreparationOwner, candidate.PreparationFence, candidate.PreparationTarget = work.Claimant, work.Fence, work.Target
			if outcome, err := s.ConfirmArtifact(ctx, req.Artifact); err != nil || outcome != tools.ArtifactConfirmed {
				t.Fatalf("confirm artifact: %s %v", outcome, err)
			}
			if ok, err := s.CompleteEnvironmentResolutionCAS(ctx, profile.ID, profile.Revision, req.Fingerprint, candidate, at); err != nil || !ok {
				t.Fatalf("publish after busy: accepted=%t err=%v", ok, err)
			}
			if admittedRelease(t, ctx, s, f.owner, profile.ID) != candidate.ReleaseID() {
				t.Fatal("the confirmed candidate did not replace Ready")
			}
		})
	}
}

func TestArtifactLocalFailureBudgetSurvivesRestart(t *testing.T) {
	s, ctx, uri := catalogIntegrationStore(t)
	now := time.Now().UTC()
	a := tools.Artifact{BuildKey: strings.Repeat("7", 64), Tool: "gitlab-cli", Version: "1.116.0", SourceIdentity: "immutable", SourceURL: "https://example.invalid/tool", Integrity: strings.Repeat("a", 64), Platform: "linux/amd64", BaseImage: "sha256:" + strings.Repeat("b", 64), RecipeRevision: tools.CurrentRecipeRevision, Status: tools.ArtifactQueued}
	_, _, err := s.EnsureArtifact(ctx, a, 4)
	if err != nil {
		t.Fatal(err)
	}
	var firstDeadline time.Time
	for i := int64(1); i <= 3; i++ {
		claim, ok, err := s.ClaimArtifact(ctx, "worker", time.Minute)
		if err != nil || !ok {
			t.Fatalf("claim %d=%v,%v", i, ok, err)
		}
		if i == 1 {
			firstDeadline = claim.CycleDeadline
		}
		if firstDeadline.IsZero() || !claim.CycleDeadline.Equal(firstDeadline) {
			t.Fatalf("claim %d changed the first deadline: %v, want %v", i, claim.CycleDeadline, firstDeadline)
		}
		active, ok, err := s.StartArtifactExecution(ctx, claim, now)
		if err != nil || !ok || active.ExecutionAttempts != i || !active.CycleDeadline.Equal(firstDeadline) {
			t.Fatalf("execution %d=%+v,%v", i, active, err)
		}
		if ok, err := s.AdvanceArtifact(ctx, a.BuildKey, "worker", active.Generation, tools.ArtifactBuilding, "publishing"); err != nil || !ok {
			t.Fatal(err)
		}
		if ok, err := s.AdvanceArtifact(ctx, a.BuildKey, "worker", active.Generation-1, tools.ArtifactBuilding, "ready"); err != nil || ok {
			t.Fatal("stale progress accepted")
		}
		failure := tools.Failure{Class: tools.FailureInfrastructure, Code: "engine_unavailable", Stage: "publishing", Message: "Image storage is unavailable."}
		if ok, err := s.RecordArtifactFailure(ctx, a.BuildKey, "worker", active.Generation, failure); err != nil || !ok {
			t.Fatal(err)
		}
		saved, err := s.Artifact(ctx, a.BuildKey)
		if err != nil || saved.ExecutionAttempts != i || saved.BuildFailureCount != 0 || saved.InfrastructureRetries != i || !saved.CycleDeadline.Equal(firstDeadline) {
			t.Fatalf("persisted budget=%+v,%v", saved, err)
		}
		if i == 3 && saved.Status != tools.ArtifactFailed {
			t.Fatal("registry failure retries forever")
		}
		if _, err := s.database.Collection(ToolArtifactsCollection).UpdateOne(ctx, bson.M{"_id": a.BuildKey}, bson.M{"$set": bson.M{"next_attempt_at": time.Unix(0, 0)}}); err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			restarted, err := Open(ctx, uri)
			if err != nil {
				t.Fatal(err)
			}
			defer restarted.Close(context.Background())
			s = restarted
		}
	}
	if _, ok, err := s.ClaimArtifact(ctx, "new-worker", time.Minute); err != nil || ok {
		t.Fatal("exhausted artifact executed after restart")
	}
	failed, _ := s.Artifact(ctx, a.BuildKey)
	if _, err := s.RetryArtifact(ctx, a.BuildKey, failed.Generation, "retry", 4); !errors.Is(err, tools.ErrRetryConflict) {
		t.Fatal("artifact cooldown bypassed")
	}
	if ok, err := s.CompleteArtifactCleanup(ctx, a.BuildKey, failed.Generation); err != nil || !ok {
		t.Fatal(err)
	}
	_, err = s.database.Collection(ToolArtifactsCollection).UpdateOne(ctx, bson.M{"_id": a.BuildKey}, bson.M{"$set": bson.M{"updated_at": time.Now().Add(-time.Minute)}})
	if err != nil {
		t.Fatal(err)
	}
	retried, err := s.RetryArtifact(ctx, a.BuildKey, failed.Generation, "retry", 4)
	if err != nil || retried.ExecutionAttempts != 0 || retried.SourceIdentity != a.SourceIdentity {
		t.Fatalf("retry=%+v,%v", retried, err)
	}
	again, err := s.RetryArtifact(ctx, a.BuildKey, failed.Generation, "retry", 4)
	if err != nil || !again.CycleStartedAt.Equal(retried.CycleStartedAt) {
		t.Fatal("duplicate receipt reset deadline")
	}
	t.Log("artifact-local-failure-budget: PASS; 3 persisted executions across restart; no recipe failure consumed; stale progress rejected; exhausted stops; explicit receipt resets once")
}

func TestProfileDesiredObservationFencesLateReuse(t *testing.T) {
	s, ctx, _ := catalogIntegrationStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	profile := environment.Profile{ID: "profile-observation", OwnerID: "owner", Name: "Observation", Active: true, Revision: 1, Status: "preparing", Definition: environment.Definition{Tools: []environment.ToolChoice{}, Services: []environment.ServiceChoice{}}, CreatedAt: now, UpdatedAt: now}
	if err := s.CreateEnvironmentProfile(ctx, profile); err != nil {
		t.Fatal(err)
	}
	first := environment.Resolution{ResolvedAt: now, Platform: tools.DefaultPlatform, BaseImage: "base", BuildContract: "contract", InstallerIdentity: "mise", BuildInputDigest: "lock-v1", Tools: []environment.Tool{}, Services: []environment.Service{}}
	first.WorkspaceBuildKey, first.EnvironmentFingerprint, _ = first.Identity()
	if ok, err := s.SetEnvironmentDesiredCAS(ctx, profile.ID, 1, first, now); err != nil || !ok {
		t.Fatal(err)
	}
	second := first
	second.ResolvedAt = now
	second.ObservedDesiredAt = &first.ResolvedAt
	second.ObservedDesiredFingerprint = first.EnvironmentFingerprint
	second.ObservedDesiredValidUntil = first.ValidUntil
	second.BuildInputDigest = "lock-v2"
	second.WorkspaceBuildKey, second.EnvironmentFingerprint, _ = second.Identity()
	if ok, err := s.SetEnvironmentDesiredCAS(ctx, profile.ID, 1, second, second.ResolvedAt); err != nil || !ok {
		t.Fatal(err)
	}
	// A began from V1 and resumes after B published V2. A's later wall clock
	// cannot confer authority on its old read, even within one profile revision.
	late := first
	late.ObservedDesiredAt = &first.ResolvedAt
	late.ObservedDesiredFingerprint = first.EnvironmentFingerprint
	late.ObservedDesiredValidUntil = first.ValidUntil
	late.ResolvedAt = now.Add(2 * time.Second)
	if ok, err := s.SetEnvironmentDesiredCAS(ctx, profile.ID, 1, late, late.ResolvedAt); err != nil || ok {
		t.Fatalf("late reuse rolled back desired: %v %v", ok, err)
	}
	second.WorkspaceImage = "sha256:" + strings.Repeat("b", 64)
	second.LocalImage = localTestImage(second.WorkspaceImage)
	if ok, err := s.CompleteEnvironmentResolutionCAS(ctx, profile.ID, 1, second.EnvironmentFingerprint, second, second.ResolvedAt); err != nil || !ok {
		t.Fatal(err)
	}
	late = second
	late.ResolvedAt = now.Add(3 * time.Second)
	if ok, err := s.CompleteEnvironmentResolutionCAS(ctx, profile.ID, 1, late.EnvironmentFingerprint, late, late.ResolvedAt); err != nil || ok {
		t.Fatal("late Ready invented a new observation")
	}
	// Same fingerprint and same stored millisecond, but renewed freshness.
	renewed := second
	renewed.ValidUntil = now.Add(time.Hour)
	renewed.ObservedDesiredAt = &second.ResolvedAt
	renewed.ObservedDesiredFingerprint = second.EnvironmentFingerprint
	renewed.ObservedDesiredValidUntil = second.ValidUntil
	if ok, err := s.SetEnvironmentDesiredCAS(ctx, profile.ID, 1, renewed, now); err != nil || !ok {
		t.Fatal(err)
	}
	stale := second
	stale.ObservedDesiredAt = &second.ResolvedAt
	stale.ObservedDesiredFingerprint = second.EnvironmentFingerprint
	stale.ObservedDesiredValidUntil = second.ValidUntil
	if ok, err := s.SetEnvironmentDesiredCAS(ctx, profile.ID, 1, stale, now); err != nil || ok {
		t.Fatal("same-millisecond old freshness replaced renewal")
	}
	if ok, err := s.CompleteEnvironmentResolutionCAS(ctx, profile.ID, 1, second.EnvironmentFingerprint, second, now); err != nil || ok {
		t.Fatal("old Ready replaced same-millisecond renewal")
	}

}

func TestArtifactDeadlineFencesSuccessfulPublication(t *testing.T) {
	s, ctx, _ := catalogIntegrationStore(t)
	artifact := tools.Artifact{BuildKey: strings.Repeat("c", 64), Tool: "gitlab-cli", Version: "1.0.0", SourceIdentity: "frozen", SourceURL: "https://example.invalid/release", Integrity: strings.Repeat("a", 64), Platform: tools.DefaultPlatform, BaseImage: "base", RecipeRevision: tools.CurrentRecipeRevision, Status: tools.ArtifactQueued}
	if _, _, err := s.EnsureArtifact(ctx, artifact, 2); err != nil {
		t.Fatal(err)
	}
	claimed, ok, err := s.ClaimArtifact(ctx, "worker", time.Minute)
	if err != nil || !ok {
		t.Fatal(err)
	}
	// Each failpoint executes the write, then loses its acknowledgement.
	lostAck := func(command string) {
		t.Helper()
		err := s.client.Database("admin").RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: bson.M{"times": 1}}, {Key: "data", Value: bson.M{"failCommands": bson.A{command}, "writeConcernError": bson.M{"code": 64, "errmsg": "lost artifact acknowledgement"}}}}).Err()
		if err != nil {
			t.Fatal(err)
		}
	}
	lostAck("update")
	if ok, err := s.AdvanceArtifact(ctx, artifact.BuildKey, "worker", claimed.Generation, tools.ArtifactBuilding, "dependency_check"); err != nil || !ok {
		t.Fatalf("progress lost ack: %v %v", ok, err)
	}
	frozen := []byte("immutable selected bytes")
	digest := strings.Repeat("e", 64)
	lostAck("findAndModify")
	if a, ok, err := s.FreezeArtifactBuildInput(ctx, artifact.BuildKey, "worker", claimed.Generation, frozen, digest); err != nil || !ok || string(a.BuildInput) != string(frozen) {
		t.Fatalf("freeze lost ack: %v %v %+v", ok, err, a)
	}
	if _, ok, err := s.FreezeArtifactBuildInput(ctx, artifact.BuildKey, "worker", claimed.Generation, []byte("changed"), digest); err != nil || ok {
		t.Fatal("different frozen bytes were accepted")
	}
	proof := tools.ArtifactEvidence{SchemaVersion: tools.CapabilityEvidenceVersion, Image: "sha256:" + strings.Repeat("d", 64), LocalImage: localTestImage("sha256:" + strings.Repeat("d", 64)), BuildKey: artifact.BuildKey, Tool: artifact.Tool, Version: artifact.Version, SourceIdentity: artifact.SourceIdentity, SourceIntegrity: artifact.Integrity, Platform: artifact.Platform, BaseImage: artifact.BaseImage, RecipeRevision: artifact.RecipeRevision}
	proof.BuildInputDigest = digest
	evidence, _ := json.Marshal(proof)
	if _, err := s.database.Collection(ToolArtifactsCollection).UpdateOne(ctx, bson.M{"_id": artifact.BuildKey}, bson.M{"$set": bson.M{"cycle_deadline": time.Now().Add(-time.Second)}}); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.CompleteArtifact(ctx, artifact.BuildKey, "worker", claimed.Generation, proof.Image, string(evidence)); err != nil || ok {
		t.Fatalf("publication after deadline: %v %v", ok, err)
	}
	if _, err := s.database.Collection(ToolArtifactsCollection).UpdateOne(ctx, bson.M{"_id": artifact.BuildKey}, bson.M{"$set": bson.M{"cycle_deadline": time.Now().Add(time.Minute)}}); err != nil {
		t.Fatal(err)
	}
	before, _ := s.Artifact(ctx, artifact.BuildKey)
	lostAck("update")
	if ok, err := s.CompleteArtifact(ctx, artifact.BuildKey, "worker", claimed.Generation, proof.Image, string(evidence)); err != nil || !ok {
		t.Fatal(err)
	}
	after, _ := s.Artifact(ctx, artifact.BuildKey)
	if after.Progress.Revision <= before.Progress.Revision || after.Progress.Stage != "ready" {
		t.Fatal("Ready lost terminal progress transition")
	}
}

func TestProfileFreezeBudgetAndSharedArtifactRetryTargets(t *testing.T) {
	s, ctx, uri := catalogIntegrationStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	profile := environment.Profile{ID: "freeze-budget", OwnerID: "owner", Name: "Freeze budget", Revision: 1, Definition: environment.Definition{Tools: []environment.ToolChoice{}, Services: []environment.ServiceChoice{}}, CreatedAt: now, UpdatedAt: now}
	if err := s.CreateEnvironmentProfile(ctx, profile); err != nil {
		t.Fatal(err)
	}
	var originalDeadline time.Time
	at := now
	for attempt := int64(1); attempt <= 3; attempt++ {
		claimed, ok, err := s.ClaimEnvironmentPreparation(ctx, profile, "freezing_inputs", "same-immutable-inputs", "worker", at)
		if err != nil || !ok || claimed.Attempts != attempt {
			t.Fatalf("attempt %d: %v %v %+v", attempt, ok, err, claimed)
		}
		if attempt == 1 {
			originalDeadline = claimed.Deadline
		} else if !claimed.Deadline.Equal(originalDeadline) {
			t.Fatal("restart reset freeze deadline")
		}
		failure := tools.Failure{Class: tools.FailureInfrastructure, Code: "tool_freeze_failed", Message: "Selected inputs could not be frozen."}
		if ok, err := s.FinishEnvironmentPreparation(ctx, profile, claimed, &failure, at); err != nil || !ok {
			t.Fatal(err)
		}
		at = at.Add(20 * time.Second)
		if attempt == 1 {
			reopened, err := Open(ctx, uri)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close(context.Background())
			s = reopened
		}
	}
	if _, ok, err := s.ClaimEnvironmentPreparation(ctx, profile, "freezing_inputs", "same-immutable-inputs", "restarted", at); err != nil || ok {
		t.Fatal("automatic fourth freeze was admitted")
	}
	resolution := environment.Resolution{ResolvedAt: now, Platform: tools.DefaultPlatform, BaseImage: "base", BuildContract: "contract", InstallerIdentity: "mise", BuildInputDigest: strings.Repeat("b", 64), Tools: []environment.Tool{}, Services: []environment.Service{}}
	resolution.WorkspaceBuildKey, resolution.EnvironmentFingerprint, _ = resolution.Identity()
	artifact, _, err := s.EnsureArtifact(ctx, tools.Artifact{Kind: tools.ArtifactWorkspaceEnvironment, BuildKey: resolution.WorkspaceBuildKey, Environment: &resolution, Platform: resolution.Platform, BaseImage: resolution.BaseImage, BuildInput: []byte("immutable"), BuildInputDigest: resolution.BuildInputDigest, Status: tools.ArtifactQueued}, 2)
	if err != nil {
		t.Fatal(err)
	}
	claim, ok, err := s.ClaimArtifact(ctx, "worker", time.Minute)
	if err != nil || !ok {
		t.Fatal(err)
	}
	if ok, err := s.RecordArtifactFailure(ctx, claim.BuildKey, claim.Claimant, claim.Generation, tools.Failure{Class: tools.FailureConfiguration, Code: "registry_auth_failed", Stage: "materializer_probe", Message: "Image storage rejected credentials."}); err != nil || !ok {
		t.Fatal(err)
	}
	if ok, err := s.CompleteArtifactCleanup(ctx, claim.BuildKey, claim.Generation); err != nil || !ok {
		t.Fatal(err)
	}
	if _, err := s.database.Collection(ToolArtifactsCollection).UpdateOne(ctx, bson.M{"_id": artifact.BuildKey}, bson.M{"$set": bson.M{"updated_at": now.Add(-time.Minute)}}); err != nil {
		t.Fatal(err)
	}
	var profiles []environment.Profile
	for _, id := range []string{"shared-a", "shared-b"} {
		p := profile
		p.ID = id
		p.Name = id
		p.Work = nil
		if err := s.CreateEnvironmentProfile(ctx, p); err != nil {
			t.Fatal(err)
		}
		if ok, err := s.SetEnvironmentDesiredCAS(ctx, id, 1, resolution, now); err != nil || !ok {
			t.Fatal(err)
		}
		p, err = s.EnvironmentProfile(ctx, "owner", id)
		if err != nil {
			t.Fatal(err)
		}
		profiles = append(profiles, p)
	}
	projected, err := s.ProjectEnvironmentProfiles(ctx, profiles, tools.ServiceConfig{}, now)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range projected {
		if !p.Preparation.CanRetry || p.Preparation.ArtifactGeneration != claim.Generation {
			t.Fatalf("shared projection=%+v", p.Preparation)
		}
		accepted, err := s.RequestEnvironmentRetryCAS(ctx, "owner", p.ID, 1, p.Preparation.Identity, tools.ServiceConfig{}, now)
		if err != nil || accepted.RetryArtifactGeneration != claim.Generation || accepted.RetryFingerprint != resolution.EnvironmentFingerprint {
			t.Fatalf("accepted target=%+v %v", accepted, err)
		}
	}
	// An ambiguous acknowledgement must join the original receipt, and the
	// other profile's generation-bound command must not reset it a second time.
	err = s.client.Database("admin").RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: bson.M{"times": 1}}, {Key: "data", Value: bson.M{"failCommands": bson.A{"findAndModify"}, "writeConcernError": bson.M{"code": 64, "errmsg": "lost Retry acknowledgement"}}}}).Err()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = s.client.Database("admin").RunCommand(context.Background(), bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}).Err()
	})
	retried, err := s.RetryArtifact(ctx, artifact.BuildKey, claim.Generation, "shared-a-retry", 2)
	if err != nil || retried.ExecutionAttempts != 0 || string(retried.BuildInput) != "immutable" {
		t.Fatalf("lost Retry acknowledgement: %+v %v", retried, err)
	}
	if _, err := s.RetryArtifact(ctx, artifact.BuildKey, claim.Generation, "shared-b-retry", 2); !errors.Is(err, tools.ErrRetryConflict) {
		t.Fatalf("shared artifact reset twice: %v", err)
	}
	current, _ := s.Artifact(ctx, artifact.BuildKey)
	if !current.CycleStartedAt.Equal(retried.CycleStartedAt) {
		t.Fatal("second profile reset retry cycle")
	}
}

// Blocking the actual Mongo command gives both orders of the read/CAS race
// without a product hook or a timing-dependent goroutine sleep.
func testProfileRetryClaimRace(t *testing.T, s *Store, ctx context.Context, claimFirst bool) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Millisecond)
	p := environment.Profile{ID: t.Name(), OwnerID: "owner", Name: t.Name(), Revision: 1, Definition: environment.Definition{Tools: []environment.ToolChoice{}, Services: []environment.ServiceChoice{}}, CreatedAt: now, UpdatedAt: now}
	if err := s.CreateEnvironmentProfile(ctx, p); err != nil {
		t.Fatal(err)
	}
	old, ok, err := s.ClaimEnvironmentPreparation(ctx, p, "freezing_inputs", "old-inputs", "old-worker", now)
	if err != nil || !ok {
		t.Fatalf("old claim: %v %v", ok, err)
	}
	failure := tools.Failure{Class: tools.FailureConfiguration, Code: "freeze_invalid", Message: "Selected inputs could not be frozen."}
	if ok, err := s.FinishEnvironmentPreparation(ctx, p, old, &failure, now); err != nil || !ok {
		t.Fatalf("old failure: %v %v", ok, err)
	}
	at := now.Add(tools.ArtifactRetryCooldown + time.Second)
	stored, err := s.EnvironmentProfile(ctx, p.OwnerID, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	projected, err := s.ProjectEnvironmentProfiles(ctx, []environment.Profile{stored}, tools.ServiceConfig{}, at)
	if err != nil || !projected[0].Preparation.CanRetry {
		t.Fatalf("old projection: %+v %v", projected, err)
	}
	token := projected[0].Preparation.Identity
	admin := s.client.Database("admin")
	var configured struct {
		Count int64 `bson:"count"`
	}
	err = admin.RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: bson.M{"times": 1}}, {Key: "data", Value: bson.M{"failCommands": bson.A{"findAndModify"}, "blockConnection": true, "blockTimeMS": 1500}}}).Decode(&configured)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = admin.RunCommand(context.Background(), bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}).Err()
	})
	type result struct {
		work environment.PreparationWork
		ok   bool
		err  error
	}
	completed := make(chan result, 1)
	go func() {
		if claimFirst {
			_, err := s.RequestEnvironmentRetryCAS(ctx, p.OwnerID, p.ID, 1, token, tools.ServiceConfig{}, at)
			completed <- result{err: err}
		} else {
			w, ok, err := s.ClaimEnvironmentPreparation(ctx, p, "freezing_inputs", "new-inputs", "new-worker", at)
			completed <- result{work: w, ok: ok, err: err}
		}
	}()
	if err := admin.RunCommand(ctx, bson.D{{Key: "waitForFailPoint", Value: "failCommand"}, {Key: "timesEntered", Value: configured.Count + 1}}).Err(); err != nil {
		t.Fatal(err)
	}
	var next environment.PreparationWork
	if claimFirst {
		next, ok, err = s.ClaimEnvironmentPreparation(ctx, p, "freezing_inputs", "new-inputs", "new-worker", at)
		if err != nil || !ok {
			t.Fatalf("concurrent claim: %v %v", ok, err)
		}
		if ok, err := s.FinishEnvironmentPreparation(ctx, p, next, &failure, at); err != nil || !ok {
			t.Fatalf("new failure: %v %v", ok, err)
		}
	} else {
		accepted, err := s.RequestEnvironmentRetryCAS(ctx, p.OwnerID, p.ID, 1, token, tools.ServiceConfig{}, at)
		if err != nil || !accepted.RetryRequested || accepted.RetryWorkFence != old.Fence {
			t.Fatalf("concurrent Retry: %+v %v", accepted, err)
		}
	}
	var resumed result
	select {
	case resumed = <-completed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if claimFirst {
		if !errors.Is(resumed.err, environment.ErrProfileConflict) {
			t.Fatalf("stale Retry crossed a new claim: %v", resumed.err)
		}
	} else {
		if resumed.err != nil || resumed.ok {
			t.Fatalf("stale claim crossed an accepted Retry: %+v", resumed)
		}
		next, ok, err = s.ClaimEnvironmentPreparation(ctx, p, "freezing_inputs", "new-inputs", "new-worker", at)
		if err != nil || !ok {
			t.Fatalf("fresh claim: %v %v", ok, err)
		}
		if ok, err := s.FinishEnvironmentPreparation(ctx, p, next, &failure, at); err != nil || !ok {
			t.Fatalf("new failure: %v %v", ok, err)
		}
	}
	stored, err = s.EnvironmentProfile(ctx, p.OwnerID, p.ID)
	if err != nil || stored.RetryRequested || stored.Work == nil || stored.Work.Fence != next.Fence {
		t.Fatalf("Retry stuck behind work: %+v %v", stored, err)
	}
	projected, err = s.ProjectEnvironmentProfiles(ctx, []environment.Profile{stored}, tools.ServiceConfig{}, at.Add(tools.ArtifactRetryCooldown+time.Second))
	if err != nil || !projected[0].Preparation.CanRetry {
		t.Fatalf("new failure cannot be retried: %+v %v", projected, err)
	}
	t.Log("profile-retry-claim-race: PASS; observed intent and work fence reject stale CAS; failed current work remains retryable")
}
