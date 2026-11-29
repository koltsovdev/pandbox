//go:build e2e

package httpapi

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/installation"
	"github.com/koltsovdev/pandbox/internal/preparationlimits"
	"github.com/koltsovdev/pandbox/internal/session"
	"github.com/koltsovdev/pandbox/internal/testutil/preparationmeasurement"
)

type measuredProbeSessions struct {
	*session.Service
	samples  chan confirmationMeasurement
	deny     atomic.Bool
	denials  chan error
	nanoCPUs int64

	// The Manager serializes these calls and waits for Delete between probes.
	container    string
	stopPIDs     func() int64
	startError   error
	measured     bool
	denialBefore int64
	denied       bool
}

type confirmationMeasurement struct {
	sample preparationmeasurement.Sample
	err    error
}

func (m *measuredProbeSessions) CreateEnvironmentProbe(ctx context.Context, profile environment.Profile, candidate environment.Resolution, key string) (session.Record, error) {
	record, err := m.Service.CreateEnvironmentProbe(ctx, profile, candidate, key)
	if err != nil || !record.IsReadyForWork() {
		return record, err
	}
	if m.deny.Swap(false) {
		m.container = record.ContainerID
		m.denied = true
		var current int
		current, m.denialBefore, m.startError = pidsPressure(ctx, m.container)
		if m.startError == nil {
			// Keep the agent and its reader alive so the real verification
			// receives the refusal when it tries to start the heavier work.
			m.startError = updateFixturePIDLimit(ctx, m.container, current+16)
		}
		return record, m.startError
	}
	if !m.measured && candidate.Browser != nil {
		for _, tool := range candidate.Tools {
			if tool.ID == "codex" {
				m.container = record.ContainerID
				first, err := preparationmeasurement.ConfirmationSnapshot(ctx, m.container, m.nanoCPUs, preparationlimits.Memory)
				m.startError = err
				if err == nil && first.PIDsSource == "sampled" {
					m.stopPIDs, m.startError = preparationmeasurement.TrackPIDs(ctx, m.container)
				}
				break
			}
		}
	}
	return record, nil
}

func (m *measuredProbeSessions) DeleteEnvironmentProbe(ctx context.Context, key string) error {
	if m.container != "" {
		if m.denied {
			err := m.startError
			if err == nil {
				err = updateFixturePIDLimit(ctx, m.container, preparationlimits.PIDs)
			}
			if err == nil {
				var after int64
				_, after, err = pidsPressure(ctx, m.container)
				if err == nil && after <= m.denialBefore {
					err = fmt.Errorf("confirmation did not hit its PID cap: before=%d after=%d", m.denialBefore, after)
				}
			}
			m.denials <- err
		} else {
			sample, err := preparationmeasurement.ConfirmationSnapshot(ctx, m.container, m.nanoCPUs, preparationlimits.Memory)
			if m.stopPIDs != nil {
				sample.PIDsPeak = max(sample.PIDsPeak, m.stopPIDs())
			}
			if m.startError != nil {
				err = m.startError
			}
			m.samples <- confirmationMeasurement{sample: sample, err: err}
			m.measured = true
		}
		m.container, m.stopPIDs, m.startError, m.denied = "", nil, nil, false
	}
	return m.Service.DeleteEnvironmentProbe(ctx, key)
}

func updateFixturePIDLimit(ctx context.Context, container string, pids int) error {
	if output, err := exec.CommandContext(ctx, "docker", "update", "--pids-limit", strconv.Itoa(pids), container).CombinedOutput(); err != nil {
		return fmt.Errorf("set fixture PID cap: %w: %s", err, output)
	}
	return nil
}

func pidsPressure(ctx context.Context, container string) (int, int64, error) {
	output, err := exec.CommandContext(ctx, "docker", "exec", container, "cat", "/sys/fs/cgroup/pids.current", "/sys/fs/cgroup/pids.events").Output()
	if err != nil {
		return 0, 0, err
	}
	var current int
	var count int64
	_, err = fmt.Sscanf(string(output), "%d\nmax %d", &current, &count)
	return current, count, err
}

func watchPreparationReadiness(t *testing.T, ctx context.Context, baseURL string, manager *installation.Manager) func() {
	t.Helper()
	ctx, stop := context.WithCancel(ctx)
	initial := manager.Authority()
	type observation struct {
		checks int
		err    error
	}
	done := make(chan observation, 1)
	go func() {
		var result observation
		defer func() { done <- result }()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		client := &http.Client{Timeout: 2 * time.Second}
		defer client.CloseIdleConnections()
		for {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/ready", nil)
			if err != nil {
				result.err = err
				return
			}
			response, err := client.Do(req)
			if err != nil {
				if ctx.Err() == nil {
					result.err = err
				}
				return
			}
			_ = response.Body.Close()
			if response.StatusCode != http.StatusOK || manager.MutationContext().Err() != nil {
				result.err = fmt.Errorf("/ready=%d, lease=%v", response.StatusCode, manager.Err())
				return
			}
			result.checks++
			select {
			case <-ticker.C:
			case <-ctx.Done():
				return
			}
		}
	}()
	return func() {
		stop()
		observed := <-done
		current := manager.Authority()
		if observed.err != nil || observed.checks < 2 || manager.Err() != nil || current.Generation != initial.Generation || current.Revision <= initial.Revision {
			t.Errorf("preparation readiness and lease: checks=%d HTTP error=%v lease error=%v authority=%+v -> %+v",
				observed.checks, observed.err, manager.Err(), initial, current)
		}
		t.Logf("PANDBOX_PREPARATION_READINESS http_checks=%d lease_generation=%d lease_renewals=%d", observed.checks, current.Generation, current.Revision-initial.Revision)
	}
}
