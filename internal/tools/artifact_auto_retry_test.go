package tools

import (
	"context"
	"strings"
	"testing"
	"time"
)

type autoRetryRepository struct {
	workerRepositoryStub
	operations []string
	err        error
}

func (r *autoRetryRepository) RetryArtifact(_ context.Context, _ string, _ int64, operation string, _ int) (Artifact, error) {
	r.operations = append(r.operations, operation)
	return Artifact{}, r.err
}

func TestFailedCandidateRetriesItselfAtMostHourly(t *testing.T) {
	failedAt := time.Date(2026, 11, 3, 13, 55, 47, 0, time.UTC)
	failed := Artifact{BuildKey: strings.Repeat("7", 64), Generation: 4, Status: ArtifactFailed, UpdatedAt: failedAt}
	due, scheduled := ArtifactAutoRetryAt(failed)
	if !scheduled || due.Before(failedAt.Add(ArtifactAutoRetryInterval)) || !due.Before(failedAt.Add(ArtifactAutoRetryInterval+artifactAutoRetrySpread)) {
		t.Fatalf("retry schedule outside the hourly window: %s", due)
	}
	for _, tc := range []struct {
		name     string
		at       time.Time
		artifact func(Artifact) Artifact
		err      error
		retried  bool
	}{
		{"before_interval", due.Add(-time.Second), func(a Artifact) Artifact { return a }, nil, false},
		{"due", due, func(a Artifact) Artifact { return a }, nil, true},
		{"cleanup_owns_attempt", due.Add(time.Hour), func(a Artifact) Artifact { a.CleanupPending = true; return a }, nil, false},
		{"not_failed", due.Add(time.Hour), func(a Artifact) Artifact { a.Status = ArtifactQueued; return a }, nil, false},
		{"queue_full", due, func(a Artifact) Artifact { return a }, ErrPreparationCapacity, false},
		{"concurrent_retry", due, func(a Artifact) Artifact { return a }, ErrRetryConflict, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repository := &autoRetryRepository{err: tc.err}
			worker, err := NewWorker(repository, []ReleaseProvider{providerStub{}}, preflightBuilder{}, WorkerConfig{Service: ServiceConfig{BaseImage: "base"}})
			if err != nil {
				t.Fatal(err)
			}
			worker.now = func() time.Time { return tc.at }
			retried, err := worker.autoRetryFailedArtifact(t.Context(), tc.artifact(failed))
			if err != nil || retried != tc.retried {
				t.Fatalf("retried=%v err=%v", retried, err)
			}
			attempted := tc.retried || tc.err != nil
			if attempted != (len(repository.operations) == 1) {
				t.Fatalf("operations=%v", repository.operations)
			}
			if attempted && repository.operations[0] != "auto-retry:"+failed.BuildKey+":4" {
				t.Fatalf("profiles sharing the artifact would not coalesce: %v", repository.operations)
			}
		})
	}
}

func TestAutoRetrySpreadsCandidatesThatFailedTogether(t *testing.T) {
	offsets := map[time.Duration]bool{}
	for _, key := range []string{"a", "b", "c", "d", "e", "f"} {
		offset := artifactAutoRetryOffset(strings.Repeat(key, 64))
		if offset < 0 || offset >= artifactAutoRetrySpread {
			t.Fatalf("offset outside spread: %s", offset)
		}
		offsets[offset] = true
	}
	if len(offsets) < 2 {
		t.Fatal("simultaneous failures would requeue at the same instant")
	}
}
