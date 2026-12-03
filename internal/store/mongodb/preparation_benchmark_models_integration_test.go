//go:build integration

package mongodb

import (
	"context"
	"github.com/koltsovdev/pandbox/internal/tools"
	"sync"
	"sync/atomic"
	"time"
)

type preparationBenchmarkResult struct {
	QueueAtCapacityConfirmed bool    `json:"queue_at_capacity_confirmed"`
	Drivers                  int     `json:"drivers"`
	AdmissionDenials         int32   `json:"mongo_admission_denials"`
	Concurrency              int     `json:"concurrency"`
	ElapsedMS                int64   `json:"elapsed_ms"`
	TotalQueueWaitMS         int64   `json:"total_queue_wait_ms"`
	MaxQueueWaitMS           int64   `json:"max_queue_wait_ms"`
	MaxBuilds                int     `json:"max_builds"`
	MaxSmokeContainers       int     `json:"max_smoke_containers"`
	SampleCount              int     `json:"docker_stats_samples"`
	PeakCPUPercent           float64 `json:"peak_cpu_percent"`
	PeakMemoryBytes          int64   `json:"peak_memory_bytes"`
	ResourceScope            string  `json:"resource_scope"`
	BarrierReleases          int     `json:"barrier_releases"`
}

type preparationBenchmarkStore struct {
	*Store
	mu        sync.Mutex
	claims    map[string]time.Time
	completed atomic.Int32
	denied    atomic.Int32
}

func (s *preparationBenchmarkStore) AcquirePreparationSlot(ctx context.Context, worker string, lease time.Duration) (tools.PreparationSlot, bool, error) {
	slot, admitted, err := s.Store.AcquirePreparationSlot(ctx, worker, lease)
	if err == nil && !admitted {
		s.denied.Add(1)
	}
	return slot, admitted, err
}

func (s *preparationBenchmarkStore) ClaimArtifact(ctx context.Context, worker string, lease time.Duration) (tools.Artifact, bool, error) {
	a, claimed, err := s.Store.ClaimArtifact(ctx, worker, lease)
	if claimed {
		s.mu.Lock()
		s.claims[a.BuildKey] = time.Now()
		s.mu.Unlock()
	}
	return a, claimed, err
}
func (s *preparationBenchmarkStore) CompleteArtifact(ctx context.Context, key, worker string, generation int64, image, evidence string) (bool, error) {
	completed, err := s.Store.CompleteArtifact(ctx, key, worker, generation, image, evidence)
	if completed && err == nil {
		s.completed.Add(1)
	}
	return completed, err
}

type preparationBenchmarkBuilder struct {
	repository      *Store
	queueAtCapacity bool
	tools.BuildxBuilder
	mu      sync.Mutex
	active  int
	maximum int
}

func (b *preparationBenchmarkBuilder) Build(ctx context.Context, a tools.Artifact) (string, string, error) {
	b.mu.Lock()
	b.active++
	b.maximum = max(b.maximum, b.active)
	active := b.active
	b.mu.Unlock()
	if active == tools.PreparationConcurrency {
		if status, err := b.repository.PreparationStatus(ctx); err == nil && status.ActiveCount == tools.PreparationConcurrency && status.QueuedCount > 0 {
			b.mu.Lock()
			b.queueAtCapacity = true
			b.mu.Unlock()
		}
	}
	defer func() { b.mu.Lock(); b.active--; b.mu.Unlock() }()
	return b.BuildxBuilder.Build(ctx, a)
}
