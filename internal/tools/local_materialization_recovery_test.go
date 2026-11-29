package tools

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestManagedMaterializationRecoveryRequiresDrainAndExactAliases(t *testing.T) {
	b, root, image := managedPublicationFixture(t)
	setFixtureBuilderStart(t, root)
	a := Artifact{BuildKey: strings.Repeat("a", 64), BuildInputDigest: strings.Repeat("b", 64),
		Platform: "linux/amd64", Generation: 1, Claimant: b.OwnerScope}
	recipe := LocalMaterializationRecipe{Artifact: a, Directory: root}
	var dispatched *MaterializationAttempt
	ctx := context.WithValue(t.Context(), materializationSinkKey{}, materializationSink(func(attempt *MaterializationAttempt) error {
		if dispatched == nil && attempt.Dispatched {
			copy := *attempt
			dispatched = &copy
		}
		return nil
	}))
	if _, err := b.materializeLocal(ctx, recipe); err != nil || dispatched == nil || dispatched.BuilderContainerID != currentManagedID {
		t.Fatalf("dispatch did not preserve the exact managed builder: %+v, %v", dispatched, err)
	}
	recipe.Artifact.Attempt = dispatched
	local, err := b.materializeLocal(t.Context(), recipe)
	if err != nil || local.ImageID != image {
		t.Fatalf("canonical output could not be recovered: %+v, %v", local, err)
	}
	// Observe a different interrupted attempt without publishing a result.
	missing := *dispatched
	missing.Candidate = nil
	missing.ID = strings.Repeat("c", 64)
	missing.Locator = "pandbox-artifact:" + missing.ID
	recipe.Artifact.Attempt = &missing
	assertPending := func(drained bool) {
		t.Helper()
		_, err := b.materializeLocal(t.Context(), recipe)
		var pending *materializationPending
		if !errors.As(err, &pending) || pending.drained != drained {
			if pending != nil {
				t.Fatalf("recovery drained=%t, want %t: %v", pending.drained, drained, pending.cause)
			}
			t.Fatalf("missing typed recovery result: %v", err)
		}
	}
	history := filepath.Join(root, "history")
	if err := os.WriteFile(history, []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	assertPending(false)
	if err := os.WriteFile(history, []byte("empty"), 0600); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(root, "aliases", managedOutputAlias(&missing))
	if err := os.WriteFile(alias, []byte(image), 0600); err != nil {
		t.Fatal(err)
	}
	assertPending(false)
	if _, err := os.Stat(alias); err != nil {
		t.Fatalf("foreign staging tag was touched: %v", err)
	}
	imageFixture := filepath.Join(root, "local-image-fixture.json")
	raw, err := os.ReadFile(imageFixture)
	if err != nil {
		t.Fatal(err)
	}
	matching := strings.Replace(string(raw), dispatched.ID, missing.ID, 1)
	if err := os.WriteFile(imageFixture, []byte(matching), 0600); err != nil {
		t.Fatal(err)
	}
	assertPending(true)
	if _, err := os.Stat(alias); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("drained owned staging tag remains: %v", err)
	}
	log, err := os.ReadFile(filepath.Join(root, "publications"))
	if err != nil || strings.TrimSpace(string(log)) != dispatched.Locator {
		t.Fatalf("recovery started a new Solve or adopted staging: %q, %v", log, err)
	}
}

func TestExpiredManagedBuildCleanupRequiresExactDrain(t *testing.T) {
	b, root, image := managedPublicationFixture(t)
	setFixtureBuilderStart(t, root)
	a := Artifact{BuildKey: strings.Repeat("a", 64), BuildInputDigest: strings.Repeat("b", 64),
		Platform: "linux/amd64", Generation: 2, Claimant: b.OwnerScope}
	var dispatched *MaterializationAttempt
	ctx := context.WithValue(t.Context(), materializationSinkKey{}, materializationSink(func(attempt *MaterializationAttempt) error {
		if dispatched == nil && attempt.Dispatched {
			copy := *attempt
			dispatched = &copy
		}
		return nil
	}))
	if _, err := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: root}); err != nil || dispatched == nil {
		t.Fatalf("fixture did not dispatch a managed attempt: %v", err)
	}
	// The exporter and publication left both aliases before their reply
	// reached the original worker. Only the old dispatch was durable.
	staged := filepath.Join(root, "aliases", managedOutputAlias(dispatched))
	if err := os.WriteFile(staged, []byte(image), 0600); err != nil {
		t.Fatal(err)
	}
	final := filepath.Join(root, "aliases", dispatched.Locator)
	history := filepath.Join(root, "history")
	if err := os.WriteFile(history, []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	a.Status, a.UpdatedAt, a.Attempt = ArtifactFailed, time.Now(), dispatched
	a.CycleDeadline = a.UpdatedAt.Add(-time.Second)
	foreign := b
	foreign.EngineID = "different-engine"
	var waiting *CleanupPendingError
	if err := foreign.cleanupUnpublishedAttempt(t.Context(), a); !errors.As(err, &waiting) ||
		waiting.Error() != ManagedCleanupDrainUnconfirmed {
		t.Fatalf("foreign Engine escaped the conservative drain policy: %v", err)
	}
	if err := b.cleanupUnpublishedAttempt(t.Context(), a); !errors.As(err, &waiting) ||
		waiting.Error() != ManagedCleanupDrainUnconfirmed || waiting.Until.After(time.Now()) {
		t.Fatalf("unconfirmed drain did not back off: %v", err)
	}
	lastTry := a
	lastTry.CleanupAttempts = ArtifactCleanupMaxAttempts - 1
	if err := b.cleanupUnpublishedAttempt(t.Context(), lastTry); !errors.As(err, &waiting) ||
		!waiting.Until.Equal(a.UpdatedAt.Add(abandonedAttemptQuietPeriod)) {
		t.Fatalf("budget exhaustion bypassed the quiet fallback: %v", err)
	}
	for _, alias := range []string{final, staged} {
		if _, err := os.Stat(alias); err != nil {
			t.Fatalf("unconfirmed drain touched %s: %v", alias, err)
		}
	}
	if err := os.WriteFile(history, []byte("empty"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := b.cleanupUnpublishedAttempt(t.Context(), a); err != nil {
		t.Fatalf("exact drained cleanup did not finish: %v", err)
	}
	for _, alias := range []string{final, staged} {
		if _, err := os.Stat(alias); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("owned alias survived %s: %v", alias, err)
		}
	}
	if out, err := os.ReadFile(filepath.Join(root, "publications")); err != nil || strings.TrimSpace(string(out)) != dispatched.Locator {
		t.Fatalf("terminal cleanup dispatched or published another image: %s %v", out, err)
	}
}

func setFixtureBuilderStart(t *testing.T, root string) {
	t.Helper()
	path := filepath.Join(root, "new-running")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data := strings.Replace(string(raw), `"State":{`, `"State":{"StartedAt":"2026-11-27T23:50:00Z",`, 1)
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
}

type interruptedBuildQueue struct {
	dependencyBudgetRepository
	pending, failed int
}

func (r *interruptedBuildQueue) DeferArtifactMaterialization(_ context.Context, a Artifact, drained bool, _ time.Time) (bool, error) {
	if a.Attempt.ID != r.artifact.Attempt.ID || a.ExecutionAttempts != r.artifact.ExecutionAttempts || drained {
		return false, errors.New("recovery replaced the attempt or its budget")
	}
	r.pending++
	return true, nil
}

func (r *interruptedBuildQueue) FailArtifact(context.Context, string, string, int64, string) (bool, error) {
	r.failed++
	return true, nil
}

type interruptedBuild struct{ calls int }

func (b *interruptedBuild) Build(context.Context, Artifact) (string, string, error) {
	b.calls++
	return "", "", &materializationPending{cause: errors.New("unconfirmed output")}
}

func TestWorkerRecoversDispatchedBuildAtExecutionLimit(t *testing.T) {
	r := &interruptedBuildQueue{dependencyBudgetRepository: dependencyBudgetRepository{
		artifact: Artifact{BuildKey: strings.Repeat("a", 64), Generation: 5, ExecutionAttempts: ArtifactMaxAttempts,
			Status: ArtifactBuilding, CycleDeadline: time.Now().Add(time.Minute),
			Attempt: &MaterializationAttempt{ID: strings.Repeat("b", 64), Dispatched: true}},
	}}
	b := &interruptedBuild{}
	w, err := NewWorker(r, []ReleaseProvider{providerStub{}}, b, WorkerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := w.BuildOne(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if b.calls != 3 || r.started != 0 || r.deferred != 0 || r.failed != 0 || r.pending != 3 {
		t.Fatalf("pending observations spent execution or dependency budget: %+v, builds=%d", r, b.calls)
	}
}
