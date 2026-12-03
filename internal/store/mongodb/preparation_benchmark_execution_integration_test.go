//go:build integration

package mongodb

import (
	"context"
	"github.com/koltsovdev/pandbox/internal/tools"
	"sync"
	"time"
)

func (r *preparationBenchmarkRun) enqueue(ctx context.Context) {
	for _, artifact := range r.fixture.artifacts {
		if _, created, err := r.repository.EnsureArtifact(ctx, artifact, 4); err != nil || !created {
			r.fixture.t.Fatalf("enqueue created=%t: %v", created, err)
		}
	}
}

func (r *preparationBenchmarkRun) buildUntilComplete(ctx context.Context) error {
	for r.repository.completed.Load() < 3 && ctx.Err() == nil {
		if err := r.worker.BuildOne(ctx); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(50 * time.Millisecond):
		}
	}
	return nil
}

func (r *preparationBenchmarkRun) execute(ctx context.Context, cancel context.CancelFunc) time.Duration {
	observerDone := make(chan error, 1)
	go func() {
		err := r.observer.sample(ctx, r.owner, &r.repository.denied)
		if err != nil {
			cancel()
		}
		observerDone <- err
	}()
	var jobs sync.WaitGroup
	failures := make(chan error, r.drivers)
	for range r.drivers {
		jobs.Add(1)
		go func() {
			defer jobs.Done()
			if err := r.buildUntilComplete(ctx); err != nil {
				failures <- err
				cancel()
			}
		}()
	}
	jobs.Wait()
	elapsed := time.Since(r.started)
	cancel()
	if err := <-observerDone; err != nil {
		r.fixture.t.Errorf("verification barrier: %v", err)
	}
	close(failures)
	for err := range failures {
		r.fixture.t.Errorf("real preparation failed: %v", err)
	}
	if r.repository.completed.Load() != 3 {
		r.fixture.t.Fatalf("completed=%d want=3 context=%v", r.repository.completed.Load(), r.fixture.parent.Err())
	}
	return elapsed
}

func (r *preparationBenchmarkRun) publicationWait(initial tools.Artifact) int64 {
	artifact, err := r.repository.Artifact(r.fixture.parent, initial.BuildKey)
	if err != nil || artifact.Status != tools.ArtifactReady || artifact.LocalImage.Validate() != nil || artifact.ExecutionAttempts != 1 {
		r.fixture.t.Fatalf("publication invalid: artifact=%+v error=%v", artifact, err)
	}
	proof, err := tools.ParseArtifactEvidence(artifact.Evidence)
	if err != nil || proof.LocalImage != artifact.LocalImage {
		r.fixture.t.Fatalf("real immutable proof invalid: %v", err)
	}
	wait := r.repository.claims[artifact.BuildKey].Sub(artifact.CreatedAt).Milliseconds()
	r.fixture.t.Logf("PANDBOX_PREPARATION_DOCKER_JOB drivers=%d capacity=%d artifact_key=%s image=%s queue_wait_ms=%d", r.drivers, tools.PreparationConcurrency, artifact.BuildKey, artifact.Image, wait)
	return wait
}

func (r *preparationBenchmarkRun) result(elapsed time.Duration) preparationBenchmarkResult {
	result := preparationBenchmarkResult{QueueAtCapacityConfirmed: r.builder.queueAtCapacity, Drivers: r.drivers, Concurrency: tools.PreparationConcurrency, AdmissionDenials: r.repository.denied.Load(), ElapsedMS: elapsed.Milliseconds(), MaxBuilds: r.builder.maximum, MaxSmokeContainers: r.observer.maximum, SampleCount: r.observer.samples, PeakCPUPercent: r.observer.cpu, PeakMemoryBytes: r.observer.memory, ResourceScope: r.observer.scope}
	for _, initial := range r.fixture.artifacts {
		wait := r.publicationWait(initial)
		result.TotalQueueWaitMS += wait
		result.MaxQueueWaitMS = max(result.MaxQueueWaitMS, wait)
	}
	status, err := r.repository.PreparationStatus(r.fixture.parent)
	if err != nil || status.ActiveCount != 0 || status.QueuedCount != 0 {
		r.fixture.t.Fatalf("slots or queue leaked: %+v %v", status, err)
	}
	if result.MaxBuilds > min(r.drivers, tools.PreparationConcurrency) ||
		result.SampleCount == 0 || r.observer.released != len(r.fixture.artifacts) {
		r.fixture.t.Fatalf("capacity or resource evidence missing: %+v", result)
	}
	result.BarrierReleases = r.observer.released
	return result
}
