//go:build integration

package mongodb

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/session"
	"github.com/koltsovdev/pandbox/internal/tools"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMaterializationRecoveryKeepsBudgetAndReleasesDrainedAttempt(t *testing.T) {
	t.Run("first claim starts the cycle", testArtifactCycleStartsOnFirstClaim)
	s, ctx, _ := catalogIntegrationStore(t)
	item := toolWorkerCrashArtifact("interrupted-managed-solve")
	if _, _, err := s.EnsureArtifact(ctx, item, 2); err != nil {
		t.Fatal(err)
	}
	claim := func() tools.Artifact {
		t.Helper()
		a, claimed, err := s.ClaimArtifact(ctx, "worker", time.Minute)
		if err != nil || !claimed || a.BuildKey != item.BuildKey {
			t.Fatalf("claim=%t %v", claimed, err)
		}
		return a
	}
	a := claim()
	executions := tools.ArtifactMaxAttempts - 1
	retries := tools.ArtifactMaxAttempts - 1
	collection := s.database.Collection(ToolArtifactsCollection)
	if _, err := collection.UpdateByID(ctx, a.BuildKey, bson.M{"$set": bson.M{
		"execution_attempts": executions, "infrastructure_retries": retries,
	}}); err != nil {
		t.Fatal(err)
	}
	attempt := &tools.MaterializationAttempt{ID: strings.Repeat("a", 64), Locator: "pandbox-artifact:" + strings.Repeat("a", 64),
		EngineID: "engine", BuilderContainerID: strings.Repeat("b", 64), Generation: a.Generation, Claimant: a.Claimant, Dispatched: true}
	if ok, err := s.SaveArtifactMaterialization(ctx, a, attempt); err != nil || !ok {
		t.Fatalf("dispatch receipt=%t %v", ok, err)
	}
	a.Attempt = attempt
	for range 3 {
		old := a
		if ok, err := s.DeferArtifactMaterialization(ctx, a, false, time.Now().UTC()); err != nil || !ok {
			t.Fatalf("observation could not defer=%t %v", ok, err)
		}
		waiting, err := s.Artifact(ctx, a.BuildKey)
		if err != nil || waiting.Attempt == nil || waiting.Attempt.ID != attempt.ID ||
			waiting.ExecutionAttempts != executions || waiting.InfrastructureRetries != retries || !waiting.CycleDeadline.Equal(a.CycleDeadline) ||
			waiting.NextAttemptAt == nil || waiting.Status != tools.ArtifactQueued {
			t.Fatalf("observation changed the attempt, counters or cycle: %+v %v", waiting, err)
		}
		if _, ok, err := s.ClaimArtifact(ctx, "early", time.Minute); err != nil || ok {
			t.Fatalf("backoff was bypassed=%t %v", ok, err)
		}
		if _, err := collection.UpdateByID(ctx, a.BuildKey, bson.M{"$set": bson.M{"next_attempt_at": time.Unix(0, 0)}}); err != nil {
			t.Fatal(err)
		}
		a = claim()
		if ok, err := s.DeferArtifactMaterialization(ctx, old, true, time.Now().UTC()); err != nil || ok {
			t.Fatalf("stale recovery cleared the attempt=%t %v", ok, err)
		}
	}
	if ok, err := s.DeferArtifactMaterialization(ctx, a, true, time.Now().UTC()); err != nil || !ok {
		t.Fatalf("drained action could not release its attempt=%t %v", ok, err)
	}
	a = claim()
	if a.Attempt != nil || a.ExecutionAttempts != executions || a.InfrastructureRetries != retries {
		t.Fatalf("drain did not return ordinary fresh work: %+v", a)
	}
	if started, ok, err := s.StartArtifactExecution(ctx, a, time.Now().UTC()); err != nil || !ok || started.ExecutionAttempts != executions+1 {
		t.Fatalf("fresh execution did not charge exactly one attempt=%t %v", ok, err)
	}
}

func testArtifactCycleStartsOnFirstClaim(t *testing.T) {
	s, ctx, _ := catalogIntegrationStore(t)
	item := toolWorkerCrashArtifact("old-queued-cycle")
	enqueued, inserted, err := s.EnsureArtifact(ctx, item, 1)
	if err != nil || !inserted {
		t.Fatalf("enqueue=%t %v", inserted, err)
	}
	if enqueued.CycleStartedAt.IsZero() || enqueued.CycleDeadline.Sub(enqueued.CycleStartedAt) != tools.ArtifactCycleBudget {
		t.Fatal("queued placeholders cannot support the previous worker")
	}
	collection := s.database.Collection(ToolArtifactsCollection)
	patch := func(fields bson.M) {
		t.Helper()
		if _, err := collection.UpdateByID(ctx, item.BuildKey, bson.M{"$set": fields}); err != nil {
			t.Fatal(err)
		}
	}
	ancient := time.Now().UTC().Add(-2 * tools.ArtifactCycleBudget)
	patch(bson.M{"created_at": ancient, "updated_at": ancient, "cycle_started_at": ancient, "cycle_deadline": ancient.Add(tools.ArtifactCycleBudget)})
	claim := func(id string) tools.Artifact {
		t.Helper()
		a, ok, err := s.ClaimArtifact(ctx, id, time.Minute)
		if err != nil || !ok || a.BuildKey != item.BuildKey {
			t.Fatalf("claim %s=%t %v", id, ok, err)
		}
		return a
	}
	first := claim("first")
	if first.CycleStartedAt.Before(time.Now().Add(-time.Minute)) ||
		first.CycleDeadline.Sub(first.CycleStartedAt) != tools.ArtifactCycleBudget {
		t.Fatalf("old queue wait reduced the first claim's budget: %v %v", first.CycleStartedAt, first.CycleDeadline)
	}
	expired := time.Now().UTC().Add(-time.Second)
	patch(bson.M{"lease_expires_at": expired})
	reclaimed := claim("reclaimed")
	if !reclaimed.CycleStartedAt.Equal(first.CycleStartedAt) || !reclaimed.CycleDeadline.Equal(first.CycleDeadline) {
		t.Fatal("reclaim before dependency observation reset the cycle")
	}
	failure := tools.Failure{Class: tools.FailureInfrastructure, Code: "fixture_blocked", Stage: "dependency_check", Message: "Fixture dependency blocked"}
	deferred, err := s.DeferArtifactDependency(ctx, reclaimed, failure, time.Now().UTC())
	if err != nil || !deferred {
		t.Fatalf("dependency deferral=%t %v", deferred, err)
	}
	patch(bson.M{"next_attempt_at": expired, "cycle_deadline": expired})
	retry := claim("dependency-retry")
	if retry.DependencyChecks != 1 || !retry.CycleStartedAt.Equal(first.CycleStartedAt) || retry.CycleDeadline.After(time.Now()) {
		t.Fatalf("expired dependency cycle was refreshed: %+v", retry)
	}
	if _, started, err := s.StartArtifactExecution(ctx, retry, time.Now().UTC()); err != nil || started {
		t.Fatalf("expired cycle started an execution=%t %v", started, err)
	}
	if completed, err := s.DeferArtifactDependency(ctx, retry, failure, time.Now().UTC()); err != nil || !completed {
		t.Fatalf("expired cycle not recorded=%t %v", completed, err)
	}
	if completed, err := s.CompleteArtifactCleanup(ctx, item.BuildKey, retry.Generation); err != nil || !completed {
		t.Fatalf("expired cycle cleanup was not recorded=%t %v", completed, err)
	}
	patch(bson.M{"updated_at": ancient})
	if _, err := s.RetryArtifact(ctx, item.BuildKey, retry.Generation, "retry-fixture", 1); err != nil {
		t.Fatal(err)
	}
	patch(bson.M{"cycle_started_at": ancient, "cycle_deadline": ancient.Add(tools.ArtifactCycleBudget)})
	ownerRetry := claim("owner-retry")
	if !ownerRetry.CycleStartedAt.After(first.CycleStartedAt.Add(-time.Second)) ||
		ownerRetry.CycleDeadline.Sub(ownerRetry.CycleStartedAt) != tools.ArtifactCycleBudget {
		t.Fatal("explicit Retry did not acquire a new first-claim cycle")
	}

	// Reproduce the previous worker's claim update against a fresh row
	// written by this version. Its normal execution deadline fence still works.
	rolledBack := toolWorkerCrashArtifact("rollback-queued-cycle")
	if _, _, err := s.EnsureArtifact(ctx, rolledBack, 2); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if _, err := collection.UpdateByID(ctx, rolledBack.BuildKey, bson.M{
		"$set": bson.M{"status": tools.ArtifactBuilding, "stage": "claimed", "claimant": "previous-worker",
			"lease_expires_at": now.Add(time.Minute), "updated_at": now},
		"$inc": bson.M{"generation": 1},
	}); err != nil {
		t.Fatal(err)
	}
	oldClaim, err := s.Artifact(ctx, rolledBack.BuildKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, started, err := s.StartArtifactExecution(ctx, oldClaim, now); err != nil || !started {
		t.Fatalf("previous worker could not start a newly queued row=%t %v", started, err)
	}
}

func TestRetireSupersededWarmArtifactsProtectsClaimsRetriesAndRoots(t *testing.T) {
	s, ctx, _ := catalogIntegrationStore(t)
	seed := func(name string, priority int) tools.Artifact {
		t.Helper()
		a := toolWorkerCrashArtifact(name)
		a.Priority = priority
		stored, inserted, err := s.EnsureArtifact(ctx, a, 8)
		if err != nil || !inserted {
			t.Fatalf("seed %s: %t %v", name, inserted, err)
		}
		return stored
	}
	claimed := seed("claimed-before-retirement", 50)
	latest := seed("current-warm", 50)
	root := seed("live-reconcile", 10)
	retried := seed("retry-before-retirement", 10)
	obsolete := seed("obsolete-warm", 10)
	fence := untouchedWarmQueueFilter(bson.A{latest.Tool})
	if a, ok, err := s.ClaimArtifact(ctx, "worker", time.Minute); err != nil || !ok || a.BuildKey != claimed.BuildKey {
		t.Fatalf("claim did not win on selected row=%t %v", ok, err)
	}
	// Simulate a Retry write after scanning, even if status and generation
	// are still as observed by the retirement scan.
	if _, err := s.database.Collection(ToolArtifactsCollection).UpdateByID(ctx, retried.BuildKey, bson.M{"$set": bson.M{
		"retry_receipt": tools.RetryReceipt{OperationID: "owner-retry", CreatedAt: time.Now().UTC()},
	}}); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{claimed.BuildKey, retried.BuildKey} {
		if err := s.retireUntouchedWarmArtifact(ctx, fence, key); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.ensurePreparationPool(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.database.Collection(ToolWorkerStateCollection).UpdateByID(ctx, tools.WorkerStateID,
		bson.M{"$set": bson.M{"target_build_keys": bson.A{root.BuildKey}}}); err != nil {
		t.Fatal(err)
	}
	if err := s.RetireSupersededWarmArtifacts(ctx, []tools.Artifact{latest}); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{claimed.BuildKey, retried.BuildKey, latest.BuildKey, root.BuildKey} {
		if _, err := s.Artifact(ctx, key); err != nil {
			t.Fatalf("protected row disappeared: %s %v", key, err)
		}
	}
	if _, err := s.Artifact(ctx, obsolete.BuildKey); !errors.Is(err, session.ErrToolUnavailable) {
		t.Fatalf("obsolete untouched row retained: %v", err)
	}
}
