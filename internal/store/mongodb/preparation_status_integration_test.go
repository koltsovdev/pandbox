//go:build integration

package mongodb

import (
	"strings"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/tools"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestPreparationQueueProjectionDistinctWorkAndHealth(t *testing.T) {
	t.Run("unclaimed inputs", testUnclaimedPreparationProfiles)
	t.Run("sandbox-confirmation", testConfirmationPreparationProfiles)
	s, ctx, _ := catalogIntegrationStore(t)
	now := time.Now().UTC()
	future := now.Add(time.Minute)
	keys := []string{}
	workspace := environment.Resolution{Platform: tools.DefaultPlatform, BaseImage: "scratch", BuildContract: "fixture", BuildInputDigest: strings.Repeat("a", 64)}
	workspace.WorkspaceBuildKey, workspace.EnvironmentFingerprint, _ = workspace.Identity()
	for _, name := range []string{"queued", "retry", "reserved", "ready", "higher-priority", "newer"} {
		fixture := toolWorkerCrashArtifact("projection-" + name)
		if name == "queued" {
			fixture = tools.Artifact{Kind: tools.ArtifactWorkspaceEnvironment, Environment: &workspace, BuildKey: workspace.WorkspaceBuildKey,
				Platform: workspace.Platform, BaseImage: workspace.BaseImage, BuildInputDigest: workspace.BuildInputDigest,
				BuildInput: []byte("frozen"), Status: tools.ArtifactQueued, Priority: 100}
		}
		a, _, err := s.EnsureArtifact(ctx, fixture, 20)
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, a.BuildKey)
	}
	for _, update := range []struct {
		key    string
		fields bson.M
	}{
		{keys[0], bson.M{"created_at": now.Add(-time.Minute)}},
		{keys[1], bson.M{"next_attempt_at": future}},
		{keys[2], bson.M{"status": tools.ArtifactReserved}},
		{keys[3], bson.M{"status": tools.ArtifactReady}},
		{keys[4], bson.M{"priority": 101}},
	} {
		if _, err := s.database.Collection(ToolArtifactsCollection).UpdateOne(ctx, bson.M{"_id": update.key}, bson.M{"$set": update.fields}); err != nil {
			t.Fatal(err)
		}
	}
	profile := func(id string, desired *environment.Resolution, work *environment.PreparationWork) {
		t.Helper()
		p := environment.Profile{ID: id, OwnerID: "owner", Active: true, Name: id, Revision: 1, Definition: environment.Definition{Tools: []environment.ToolChoice{}, Services: []environment.ServiceChoice{}}, Status: "preparing", CreatedAt: now, UpdatedAt: now, Desired: desired, Work: work}
		if _, err := s.profileCollection().InsertOne(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"shared-a", "shared-b"} {
		profile(id, &workspace, nil)
	}
	profile("service", &environment.Resolution{WorkspaceBuildKey: keys[3], EnvironmentFingerprint: "services", Services: []environment.Service{{ID: "mongo"}}}, nil)
	work := environment.PreparationWork{Stage: "freezing_inputs", Target: "freeze", Phase: "retry_wait", Fence: 1, Attempts: 1, StartedAt: now, Deadline: future, StageStartedAt: now, UpdatedAt: now, NextAttemptAt: &future}
	profile("freeze-retry", nil, &work)
	work.Phase = "failed"
	work.NextAttemptAt = nil
	profile("freeze-failed", nil, &work)
	work.Phase = "running"
	work.Claimant = "worker"
	work.LeaseUntil = future
	profile("freeze-active", nil, &work)
	if err := s.RecordWorkerState(ctx, tools.WorkerState{InstanceID: "worker", ConfigurationFingerprint: strings.Repeat("a", 64), Status: "ready"}); err != nil {
		t.Fatal(err)
	}
	if err := s.ObservePreparationCapacity(ctx); err != nil {
		t.Fatal(err)
	}
	state, err := s.PreparationStatus(ctx)
	if err != nil || state.ActiveCount != 1 || state.QueuedCount != 4 || state.RetryCount != 2 || state.BlockedCount != 2 || state.WorkerState != "ready" || state.AvailableCount == nil || *state.AvailableCount != 0 {
		t.Fatalf("distinct work: %+v %v", state, err)
	}
	rows := checkPreparationQueueRows(t, state)
	if rows[keys[0]].Position != 2 || rows[keys[0]].Kind != tools.ArtifactWorkspaceEnvironment || rows[keys[4]].Position != 1 || rows[keys[4]].Component != "codex" || rows[keys[5]].Position != 3 || rows["service"].Stage != environment.StageSandboxConfirmation {
		t.Fatalf("wrong positions or identities: %+v", rows)
	}
	for key, want := range map[string]string{keys[1]: "retry", keys[2]: "blocked", "service": "queued", "freeze-active": "active"} {
		if item := rows[key]; item.State != want || item.Position != 0 {
			t.Fatalf("unranked %s: %+v", key, item)
		}
	}
	// The same live profile step already represented by a durable slot must not
	// be counted again through its profile document.
	slot := tools.PreparationSlot{OperationID: "existing-profile", WorkerID: "worker", ProfileID: "freeze-active", Kind: "profile", Stage: "freezing_inputs", StartedAt: now, LeaseUntil: future}
	if _, err := s.database.Collection(ToolWorkerStateCollection).UpdateOne(ctx, bson.M{"_id": tools.WorkerStateID}, bson.M{"$set": bson.M{"preparation_slots": bson.A{slot}}}); err != nil {
		t.Fatal(err)
	}
	state, err = s.PreparationStatus(ctx)
	if err != nil || state.ActiveCount != 1 {
		t.Fatalf("duplicated claim: %+v %v", state, err)
	}
	checkPreparationQueueRows(t, state)
	recovering := tools.PreparationSlot{OperationID: "recovery", WorkerID: "worker", BuildKey: keys[0], Kind: "build", Stage: "building", StartedAt: now, LeaseUntil: now.Add(-time.Second)}
	pool := s.database.Collection(ToolWorkerStateCollection)
	if _, err := pool.UpdateOne(ctx, bson.M{"_id": tools.WorkerStateID}, bson.M{"$push": bson.M{"preparation_slots": recovering}}); err != nil {
		t.Fatal(err)
	}
	state, err = s.PreparationStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if item := checkPreparationQueueRows(t, state)[keys[0]]; item.Stage != "recovering" || item.State != "active" || item.Position != 0 {
		t.Fatalf("retained slot: %+v", item)
	}
	if _, err := pool.UpdateOne(ctx, bson.M{"_id": tools.WorkerStateID}, bson.M{"$pull": bson.M{"preparation_slots": bson.M{"operation_id": recovering.OperationID}}}); err != nil {
		t.Fatal(err)
	}
	for _, scenario := range []struct {
		name, expected string
		fields         bson.M
	}{
		{"expired build-loop observation with a live heartbeat", "unavailable", bson.M{"preparation_applied_at": now.Add(-time.Minute)}},
		{"blocked worker", "blocked", bson.M{"preparation_applied_at": now, "status": "blocked"}},
		{"blocked builder", "blocked", bson.M{"status": "ready", "builder": tools.WorkerCondition{Status: "blocked", Code: "builder_unavailable", ValidUntil: future}}},
		{"expired heartbeat", "unavailable", bson.M{"heartbeat_at": now.Add(-time.Minute)}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			if _, err := s.database.Collection(ToolWorkerStateCollection).UpdateOne(ctx, bson.M{"_id": tools.WorkerStateID}, bson.M{"$set": scenario.fields}); err != nil {
				t.Fatal(err)
			}
			state, err := s.PreparationStatus(ctx)
			if err != nil || state.WorkerState != scenario.expected || state.AvailableCount != nil || state.ActiveCount != 1 || state.QueuedCount != 4 {
				t.Fatalf("worker health or real counts: %+v %v", state, err)
			}
			for _, row := range checkPreparationQueueRows(t, state) {
				if row.Position != 0 {
					t.Fatalf("unhealthy queue advertised a position: %+v", row)
				}
			}
		})
	}
	for _, key := range []string{keys[4], keys[0], keys[5]} {
		claimed, ok, err := s.ClaimArtifact(ctx, "fixture-claim", time.Minute)
		if err != nil || !ok || claimed.BuildKey != key {
			t.Fatalf("claim differs from displayed order: got %q, want %q: %v", claimed.BuildKey, key, err)
		}
	}
}

func checkPreparationQueueRows(t *testing.T, state tools.PreparationStatus) map[string]tools.PreparationQueueItem {
	t.Helper()
	if state.Queue == nil || state.Queue.Omitted != 0 {
		t.Fatalf("missing or truncated fixture detail: %+v", state.Queue)
	}
	rows, counts := map[string]tools.PreparationQueueItem{}, map[string]int{}
	for _, item := range state.Queue.Items {
		key := item.BuildKey + item.ProfileID
		if _, duplicate := rows[key]; duplicate {
			t.Fatalf("duplicate queue entry: %+v", item)
		}
		rows[key] = item
		counts[item.State]++
	}
	if counts["active"] != state.ActiveCount || counts["queued"] != state.QueuedCount || counts["retry"] != state.RetryCount || counts["blocked"] != state.BlockedCount {
		t.Fatalf("count and detail disagree: %v, %+v", counts, state)
	}
	return rows
}

func testConfirmationPreparationProfiles(t *testing.T) {
	s, ctx, _ := catalogIntegrationStore(t)
	now := time.Now().UTC()
	future := now.Add(time.Minute)
	workspace, _, err := s.EnsureArtifact(ctx, toolWorkerCrashArtifact("confirmation-projection"), 20)
	if err != nil {
		t.Fatal(err)
	}
	image := artifact.LocalImage{EngineID: "fixture", ImageID: "sha256:" + strings.Repeat("a", 64), Platform: workspace.Platform}
	if _, err := s.database.Collection(ToolArtifactsCollection).UpdateOne(ctx, bson.M{"_id": workspace.BuildKey}, bson.M{"$set": bson.M{"status": tools.ArtifactReady, "image": image.ImageID, "local_image": image, "generation": 2}}); err != nil {
		t.Fatal(err)
	}
	probe := environment.ProbeRequest{Fingerprint: "candidate", Artifact: artifact.Ref{BuildKey: workspace.BuildKey, LocalImage: image, Generation: 2}}
	stale := probe
	stale.Artifact.Generation--
	for _, service := range []struct {
		name     string
		services []environment.Service
	}{
		{"with-services", []environment.Service{{ID: "mongo"}}},
		{"without-services", nil},
	} {
		t.Run(service.name, func(t *testing.T) {
			for _, scenario := range []struct {
				name, phase, code, target string
				lease                     time.Time
				next                      *time.Time
				queued, retry, blocked    int
			}{
				{name: "blocked", phase: "failed", target: probe.Target(), blocked: 1},
				{name: "busy", phase: "retry_wait", code: environment.ProbeBusyCode, target: probe.Target(), next: &future, retry: 1},
				{name: "queued", phase: "running", target: stale.Target(), lease: future, queued: 1},
			} {
				t.Run(scenario.name, func(t *testing.T) {
					profile := environment.Profile{
						ID: "confirmation", OwnerID: "owner", Active: true, Name: "confirmation", Revision: 1,
						Definition: environment.Definition{Tools: []environment.ToolChoice{}, Services: []environment.ServiceChoice{}},
						Status:     "preparing", CreatedAt: now, UpdatedAt: now,
						Ready: &environment.Resolution{EnvironmentFingerprint: "published"},
						Desired: &environment.Resolution{WorkspaceBuildKey: workspace.BuildKey,
							EnvironmentFingerprint: probe.Fingerprint, Services: service.services},
						Work: &environment.PreparationWork{Stage: environment.SandboxConfirmationWorkStage,
							Target: scenario.target, Phase: scenario.phase, ReasonCode: scenario.code, Fence: 1,
							Attempts: tools.ArtifactMaxAttempts, StartedAt: now, Deadline: future, LeaseUntil: scenario.lease,
							StageStartedAt: now, UpdatedAt: now, NextAttemptAt: scenario.next},
					}
					if _, err := s.profileCollection().InsertOne(ctx, profile); err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() {
						if _, err := s.profileCollection().DeleteOne(ctx, bson.M{"_id": profile.ID}); err != nil {
							t.Error(err)
						}
					})
					state, err := s.PreparationStatus(ctx)
					if err != nil || state.ActiveCount != 0 || state.QueuedCount != scenario.queued || state.RetryCount != scenario.retry || state.BlockedCount != scenario.blocked {
						t.Fatalf("queue counts active=%d queued=%d retry=%d blocked=%d, want 0/%d/%d/%d: %v", state.ActiveCount, state.QueuedCount, state.RetryCount, state.BlockedCount, scenario.queued, scenario.retry, scenario.blocked, err)
					}
				})
			}
		})
	}
}

func testUnclaimedPreparationProfiles(t *testing.T) {
	s, ctx, _ := catalogIntegrationStore(t)
	now := time.Now().UTC()
	if err := s.ObservePreparationCapacity(ctx); err != nil {
		t.Fatal(err)
	}
	for range tools.PreparationConcurrency {
		if _, ok, err := s.AcquirePreparationSlot(ctx, "busy", time.Minute); err != nil || !ok {
			t.Fatalf("fill capacity: %v %v", ok, err)
		}
	}
	empty := environment.Definition{Tools: []environment.ToolChoice{}, Services: []environment.ServiceChoice{}}
	unresolved := environment.Definition{Tools: []environment.ToolChoice{{ID: "python", Selector: environment.Selector{Kind: environment.SelectLatest}}}, Services: []environment.ServiceChoice{}}
	for _, id := range []string{"new", "edited", "catalog-pending"} {
		definition := unresolved
		if id == "new" {
			definition = empty
		}
		profile := environment.Profile{ID: id, OwnerID: "owner", Name: id, Revision: 1, Definition: definition, CreatedAt: now, UpdatedAt: now}
		if err := s.CreateEnvironmentProfile(ctx, profile); err != nil {
			t.Fatal(err)
		}
	}
	p, err := s.UpdateEnvironmentProfileCAS(ctx, "owner", "edited", 1, "edited", empty, now)
	if err != nil || p.Work != nil || p.Desired != nil {
		t.Fatalf("edited state: %+v %v", p, err)
	}
	state, err := s.PreparationStatus(ctx)
	if err != nil || state.ActiveCount != tools.PreparationConcurrency || state.QueuedCount != 2 {
		t.Fatalf("unclaimed queue: %+v %v", state, err)
	}
	config := tools.ServiceConfig{Platform: "linux/arm64", CatalogSources: map[string]string{"tools": "fixture-source"}}
	key := config.ComponentKey("tools", "python")
	requestCatalog(t, s, ctx, key, tools.CatalogRequest{Action: "ensure"}, now)
	claim := claimCatalog(t, s, ctx, key, "catalog-worker", now)
	if ok, err := s.PublishComponentCatalogChunk(ctx, claim, tools.CatalogChunk{Complete: true, Releases: []tools.ComponentRelease{{Version: "3.13.0", Backend: "core:python"}}, Continuation: tools.CatalogContinuation{Releases: []tools.ComponentRelease{{Version: "3.13.0", Backend: "core:python"}}}}, now); err != nil || !ok {
		t.Fatalf("catalog: %v %v", ok, err)
	}
	definition := environment.Definition{Tools: []environment.ToolChoice{{ID: "python", Selector: environment.Selector{Kind: environment.SelectExact, Version: "3.13.0"}}}, Services: []environment.ServiceChoice{}}
	if err := s.CreateEnvironmentProfile(ctx, environment.Profile{ID: "custom", OwnerID: "owner", Name: "custom", Revision: 1, Definition: definition, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	state, err = tools.ReadPreparationStatus(ctx, s, config)
	if err != nil || state.QueuedCount != 3 {
		t.Fatalf("configured catalog projection: %+v %v", state, err)
	}
}
