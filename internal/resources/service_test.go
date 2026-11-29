package resources

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/koltsovdev/pandbox/internal/observability"
	appRuntime "github.com/koltsovdev/pandbox/internal/runtime"
)

func TestCollectAndHistory(t *testing.T) {
	now := time.Date(2026, 9, 3, 0, 0, 0, 0, time.UTC)
	snapshot := appRuntime.ResourceSnapshot{CapturedAt: now, TotalCPUs: 4, TotalMemoryBytes: 16 << 30}
	repository := &statisticsRepo{}
	service, err := NewService(repository, fixedMonitor{snapshot: snapshot}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	service.now = func() time.Time { return now }
	if err := service.record(t.Context(), fullSample(snapshot), 0); err != nil {
		t.Fatal(err)
	}
	if !repository.expiresAt.Equal(now.Add(Retention)) {
		t.Fatalf("expiry = %v", repository.expiresAt)
	}
	history, err := service.History(context.Background())
	if err != nil || len(history) != 1 || history[0].TotalCPUs != 4 {
		t.Fatalf("History = %+v, %v", history, err)
	}
}

func TestCollectLogsEngineResources(t *testing.T) {
	now := time.Date(2026, 11, 5, 0, 32, 0, 0, time.UTC)
	snapshot := appRuntime.ResourceSnapshot{CapturedAt: now, TotalCPUs: 8, TotalMemoryBytes: 16 << 30, RunningSessions: 2, RunningContainersMemoryBytes: 3 << 30}
	snapshot.Sessions = make([]appRuntime.SessionResources, 2)
	var output bytes.Buffer
	logger, _, err := observability.NewLogging(observability.LoggingConfig{Component: "manager"}, &output)
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewService(&statisticsRepo{}, fixedMonitor{snapshot: snapshot}, logger)
	if err != nil {
		t.Fatal(err)
	}
	sample := fullSample(snapshot)
	sample.Point.CPUCoverage = &MetricCoverage{Known: 1, Expected: 2, AgeSeconds: new(int64)}
	sample.Point.MemoryCoverage = &MetricCoverage{Known: 2, Expected: 2}
	if err := service.record(t.Context(), sample, 0); err != nil {
		t.Fatal(err)
	}
	var record map[string]any
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatalf("engine resources were not logged once: %v %s", err, output.String())
	}
	if record["event"] != "engine_resources" || record["scope"] != "engine_host" || record["engine_cpus"] != float64(8) || record["engine_memory_bytes"] != float64(16<<30) || record["running_sessions"] != float64(2) {
		t.Fatalf("engine resources record = %v", record)
	}
	if _, ok := record["sample_duration_ms"]; !ok {
		t.Fatalf("sample duration missing: %v", record)
	}
	if record["usable"] != false || record["running_containers_cpu_percent"] != float64(0) || record["running_containers_memory_bytes"] != float64(3<<30) ||
		record["cpu_coverage_known"] != float64(1) || record["cpu_coverage_expected"] != float64(2) || record["cpu_coverage_age_seconds"] != float64(0) ||
		record["memory_coverage_known"] != float64(2) || record["memory_coverage_expected"] != float64(2) {
		t.Fatalf("CPU, RAM and coverage didn't survive production logging: %v", record)
	}
	output.Reset()
	sample.Point.CPUPercent = nil
	service.logSample(t.Context(), sample, 0)
	clear(record)
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatal(err)
	}
	if _, exists := record["running_containers_cpu_percent"]; exists {
		t.Fatalf("unknown CPU was logged as a reading: %v", record)
	}
}

func TestCollectorRestartKeepsEveryMinuteAcrossBoundary(t *testing.T) {
	for _, offset := range []time.Duration{59 * time.Second, 61 * time.Second} {
		t.Run(offset.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now().UTC()
				repo := &statisticsRepo{}
				monitor := collectorMonitor{containers: 71}
				old, stop := startTestCollector(t, repo, monitor, 1)
				time.Sleep(offset)
				stop()
				stoppedAt := time.Now().UTC()
				old.CollectFinal(t.Context(), 1)
				if len(repo.computeWrites) < 2 {
					t.Fatal("collector did not write the startup and final observations")
				}
				last := repo.computeWrites[len(repo.computeWrites)-1].Point
				if !last.At.Equal(stoppedAt) || !last.CollectorShutdown || last.ManagerGeneration != 1 || !last.Usable() {
					t.Fatalf("final sample = %+v", last)
				}
				lastOld := len(repo.computeWrites)
				time.Sleep(2 * time.Second)
				restarted := time.Now()
				_, stop = startTestCollector(t, repo, monitor, 2)
				time.Sleep(startupSampleWait + time.Second)
				stop()
				if len(repo.computeWrites) <= lastOld {
					t.Fatal("the restarted collector waited for the minute tick")
				}
				first := repo.computeWrites[lastOld].Point
				if first.At.Sub(restarted) >= startupSampleWait || !first.Usable() || first.ManagerGeneration != 2 {
					t.Fatalf("first sample = %+v", first)
				}
				assertMinuteContinuity(t, start, repo.computeWrites)
			})
		})
	}
}

func assertMinuteContinuity(t *testing.T, start time.Time, samples []ComputeSample) {
	t.Helper()
	minutes := map[time.Time]bool{}
	var previous time.Time
	for _, sample := range samples {
		if !sample.Point.Usable() {
			continue
		}
		minutes[sample.Point.At.Truncate(time.Minute)] = true
		if !previous.IsZero() && sample.Point.At.Sub(previous) >= 93*time.Second {
			t.Fatalf("adjacent samples are too far apart: %s and %s", previous, sample.Point.At)
		}
		previous = sample.Point.At
	}
	for minute := start.Truncate(time.Minute); !minute.After(previous); minute = minute.Add(time.Minute) {
		if !minutes[minute] {
			t.Fatalf("no observation in %s", minute)
		}
	}
}

func TestStartupBelowCoverageBudgetRecordsDiagnosticsOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo := &statisticsRepo{}
		startedAt := time.Now()
		service, stop := startTestCollector(t, repo, collectorMonitor{ramOnly: true}, 1)
		time.Sleep(startupSampleWait + time.Second)
		stop()
		service.CollectFinal(t.Context(), 1)
		if len(repo.computeWrites) != 1 || len(repo.coarseWrites) != 0 {
			t.Fatalf("RAM-only startup writes: minute=%d coarse=%d", len(repo.computeWrites), len(repo.coarseWrites))
		}
		point := repo.computeWrites[0].Point
		if point.Usable() || point.CPUPercent != nil || point.MemoryBytes == nil || point.At.Sub(startedAt) != startupSampleWait {
			t.Fatalf("unexpected observation at the startup budget: %+v", point)
		}
	})
}

func TestStoppedCollectorWritesOnlyWithFreshDataAndMutationAuthority(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo := &statisticsRepo{}
		service, stop := startTestCollector(t, repo, collectorMonitor{}, 1)
		time.Sleep(6 * time.Second)
		stop()
		if len(repo.computeWrites) != 1 || repo.computeWrites[0].Point.CollectorShutdown {
			t.Fatalf("collector cancellation fabricated a shutdown observation: %+v", repo.computeWrites)
		}
		mutations, lostLease := context.WithCancel(t.Context())
		lostLease()
		service.CollectFinal(mutations, 1)
		time.Sleep(resourceMaxAge + time.Second)
		service.CollectFinal(t.Context(), 1)
		if len(repo.computeWrites) != 1 {
			t.Fatalf("fenced or stale collector wrote extra samples: %+v", repo.computeWrites)
		}
	})
}

func TestFinalObservationKeepsVerifiedEmptyEngineZero(t *testing.T) {
	repo := &statisticsRepo{}
	service, err := NewService(repo, fixedMonitor{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	service.now = func() time.Time { return now }
	service.sampler.replaceInventory(appRuntime.ResourceInventory{ObservedAt: now, CPUs: 4}, now)
	service.CollectFinal(t.Context(), 1)
	now = now.Add(inventoryMaxAge + time.Second)
	service.CollectFinal(t.Context(), 1)
	if len(repo.computeWrites) != 1 {
		t.Fatalf("final observations = %d, want only the fresh empty Engine reading", len(repo.computeWrites))
	}
	point := repo.computeWrites[0].Point
	if !point.CollectorShutdown || point.CPUPercent == nil || *point.CPUPercent != 0 || point.MemoryBytes == nil || *point.MemoryBytes != 0 {
		t.Fatalf("the verified zero was lost: %+v", point)
	}
}

func TestFinalObservationTimesOutWithoutLoggingAStoredSample(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo := &blockedCollectorRepository{}
		var output bytes.Buffer
		service, err := NewService(repo, fixedMonitor{}, slog.New(slog.NewJSONHandler(&output, nil)))
		if err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		service.sampler.replaceInventory(appRuntime.ResourceInventory{
			ObservedAt: started, Containers: []appRuntime.ResourceContainer{{ID: "container"}},
		}, started)
		entry := service.sampler.containers["container"]
		entry.cpu, entry.cpuAt = 1, started
		entry.memory, entry.memoryAt = 1024, started
		service.CollectFinal(t.Context(), 1)
		if elapsed := time.Since(started); elapsed != 5*time.Second || repo.attempts != 1 {
			t.Fatalf("final write took %s with %d attempts", elapsed, repo.attempts)
		}
		if bytes.Contains(output.Bytes(), []byte(`"event":"engine_resources"`)) {
			t.Fatalf("timed-out observation was logged as stored: %s", output.String())
		}
	})
}

type blockedCollectorRepository struct {
	statisticsRepo
	attempts int
}

func (r *blockedCollectorRepository) InsertStatisticsCompute(ctx context.Context, _ ComputeSample, _ bool) error {
	r.attempts++
	<-ctx.Done()
	return ctx.Err()
}

func startTestCollector(t *testing.T, repo Repository, monitor Runtime, generation uint64) (*Service, func()) {
	t.Helper()
	service, err := NewService(repo, monitor, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); service.RunCollector(ctx, time.Minute, generation) }()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return service, stop
}

type collectorMonitor struct {
	fixedMonitor
	ramOnly    bool
	containers int
}

func (m collectorMonitor) DiscoverResources(context.Context) (appRuntime.ResourceInventory, error) {
	containers := make([]appRuntime.ResourceContainer, max(m.containers, 1))
	for i := range containers {
		containers[i] = appRuntime.ResourceContainer{ID: fmt.Sprintf("container-%02d", i), SessionID: "sandbox"}
	}
	return appRuntime.ResourceInventory{EngineID: "engine", ObservedAt: time.Now(), CPUs: 4, MemoryBytes: 16 << 30,
		Containers: containers}, nil
}

func (m collectorMonitor) ReadResourceCounters(context.Context, string) (appRuntime.ResourceCounters, error) {
	now := time.Now()
	ram := uint64(1024)
	return appRuntime.ResourceCounters{ReadAt: now, CPUTime: uint64(now.UnixNano()) / 4, HasCPU: !m.ramOnly, MemoryBytes: &ram}, nil
}

type fixedMonitor struct{ snapshot appRuntime.ResourceSnapshot }

func fullSample(snapshot appRuntime.ResourceSnapshot) ComputeSample {
	point := currentComputePoint(snapshot)
	point.CPUCoverage, point.MemoryCoverage = &MetricCoverage{}, &MetricCoverage{}
	return ComputeSample{Point: point, sessions: snapshot.Sessions}
}

func (monitor fixedMonitor) ResourceSnapshot(context.Context) (appRuntime.ResourceSnapshot, error) {
	return monitor.snapshot, nil
}
func (fixedMonitor) DiscoverResources(context.Context) (appRuntime.ResourceInventory, error) {
	panic("unexpected Docker discovery")
}
func (fixedMonitor) ReadResourceCounters(context.Context, string) (appRuntime.ResourceCounters, error) {
	panic("unexpected Docker stats")
}

type memoryRepository struct {
	samples   []appRuntime.ResourceSnapshot
	expiresAt time.Time
}

func (repository *memoryRepository) InsertResourceSample(_ context.Context, sample appRuntime.ResourceSnapshot, expiresAt time.Time) error {
	repository.samples = append(repository.samples, sample)
	repository.expiresAt = expiresAt
	return nil
}

func (repository *memoryRepository) ListResourceSamples(context.Context, time.Time) ([]appRuntime.ResourceSnapshot, error) {
	return repository.samples, nil
}
