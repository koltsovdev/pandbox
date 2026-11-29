package tools

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"time"

	"github.com/koltsovdev/pandbox/internal/preparationlimits"
	"github.com/moby/moby/client"
)

const preparationCPUDeadline = 300 * time.Millisecond

type builderCPUSample struct {
	at       time.Time
	counters preparationlimits.CPUCounters
}

func sampleBuilderCPU(ctx context.Context, cli *client.Client, id string) builderCPUSample {
	stats, err := cli.ContainerStats(ctx, id, client.ContainerStatsOptions{})
	if err != nil {
		return builderCPUSample{}
	}
	defer stats.Body.Close()
	var reading struct {
		ID       string
		Read     time.Time
		CPUStats struct {
			CPUUsage struct {
				Total *uint64 `json:"total_usage"`
			} `json:"cpu_usage"`
			Throttle struct {
				Periods          *uint64
				ThrottledPeriods *uint64 `json:"throttled_periods"`
				Time             *uint64 `json:"throttled_time"`
			} `json:"throttling_data"`
		} `json:"cpu_stats"`
	}
	if err := json.NewDecoder(stats.Body).Decode(&reading); err != nil ||
		(reading.ID != "" && reading.ID != id) || reading.Read.IsZero() {
		return builderCPUSample{}
	}
	usage, throttle := reading.CPUStats.CPUUsage.Total, reading.CPUStats.Throttle
	if usage == nil || throttle.Periods == nil || throttle.ThrottledPeriods == nil || throttle.Time == nil {
		return builderCPUSample{}
	}
	return builderCPUSample{time.Now(), preparationlimits.CPUCounters{
		Usage: *usage, Periods: *throttle.Periods, ThrottledPeriods: *throttle.ThrottledPeriods, Throttled: *throttle.Time,
	}}
}

const (
	cpuStart = iota
	cpuExport
	cpuLast
	cpuAcquire
	cpuAcquired
	cpuMarkCount
)

type builderCPUMarks struct {
	ctx                                context.Context
	target                             *managedBuilderContainer
	busy                               atomic.Bool
	samples                            [cpuMarkCount]atomic.Pointer[builderCPUSample]
	exportStarted, acquisitionFinished bool
	acquisitionID                      string
}

func beginBuilderCPU(ctx context.Context, target *managedBuilderContainer) (*builderCPUMarks, context.Context) {
	if target == nil {
		return nil, ctx
	}
	m := &builderCPUMarks{ctx: context.WithoutCancel(ctx), target: target}
	m.mark(cpuStart)
	previous, _ := ctx.Value(buildxVertexObserverKey{}).(buildxVertexObserver)
	return m, context.WithValue(ctx, buildxVertexObserverKey{}, buildxVertexObserver(func(event buildxStatus) {
		m.observe(event)
		if previous != nil && event.Name != "" {
			previous(event)
		}
	}))
}

func (m *builderCPUMarks) mark(position int) {
	if m.target.State.StartedAt == "" || m.target.endpoint == "" || !m.busy.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer m.busy.Store(false)
		ctx, cancel := context.WithTimeout(m.ctx, preparationCPUDeadline)
		defer cancel()
		if cli, err := client.New(client.WithHost(m.target.endpoint)); err == nil {
			defer cli.Close()
			if sample := sampleBuilderCPU(ctx, cli, m.target.ID); !sample.at.IsZero() {
				m.samples[position].Store(&sample)
			}
		}
	}()
}

func (m *builderCPUMarks) observe(event buildxStatus) {
	if event.Cached {
		return
	}
	if event.Completed != nil {
		if event.ID != "" && event.ID == m.acquisitionID && !m.acquisitionFinished {
			m.acquisitionFinished = true
			m.mark(cpuAcquired)
		}
		return
	}
	if event.Started == nil {
		return
	}
	switch buildVertexKind(first(event.Name, event.ID)) {
	case "export":
		if !m.exportStarted {
			m.exportStarted = true
			m.mark(cpuExport)
		}
	case "acquisition":
		if m.acquisitionID == "" && event.ID != "" {
			m.acquisitionID = event.ID
			m.mark(cpuAcquire)
		}
	}
}

func (m *builderCPUMarks) report(a Artifact, attempt string, elapsed time.Duration, confirmed *managedBuilderContainer) {
	// Only samples received before the mandatory post-Solve inspection can
	// be fenced by its proof of the same builder incarnation.
	stable := confirmed != nil && confirmed.ID == m.target.ID && confirmed.State.StartedAt == m.target.State.StartedAt
	for _, window := range []struct {
		phase    string
		from, to int
	}{
		{"solve", cpuStart, cpuLast}, {"pre_export", cpuStart, cpuExport},
		{"export_load", cpuExport, cpuLast}, {"first_acquisition_window", cpuAcquire, cpuAcquired},
	} {
		if window.from == cpuAcquire && m.acquisitionID == "" {
			continue
		}
		from, to := m.samples[window.from].Load(), m.samples[window.to].Load()
		wall := time.Duration(0)
		if window.from == cpuStart && window.to == cpuLast {
			wall = elapsed
		}
		if stable && from != nil && to != nil && from.at.Before(to.at) && to.at.Before(confirmed.inspectStarted) {
			logPreparationCPU(m.ctx, a, attempt, window.phase, to.at.Sub(from.at), from.counters, to.counters, 1000, true)
		} else {
			logPreparationCPU(m.ctx, a, attempt, window.phase, wall, preparationlimits.CPUCounters{}, preparationlimits.CPUCounters{}, 1000, false)
		}
	}
}
