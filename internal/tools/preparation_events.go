package tools

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/koltsovdev/pandbox/internal/diagnostics"
	"github.com/koltsovdev/pandbox/internal/preparationlimits"
)

func appendPreparationCommand(args []string, image, nonce string, command ...string) []string {
	return appendObservedPreparationCommand(args, image, nonce, preparationlimits.ObserveCommand, command...)
}

func appendObservedPreparationCommand(args []string, image, nonce, observation string, command ...string) []string {
	args = append(args, "--env", preparationlimits.EvidenceNonceEnv+"="+nonce,
		"--entrypoint", "/bin/sh", image, "-c", observation, "pandbox-preparation")
	return append(args, command...)
}

func observePreparationFailure(ctx context.Context, binary, cidFile, owner string, artifact Artifact, output []byte, nonce string) preparationlimits.Events {
	events := preparationlimits.ReadEvidence(string(output), nonce)
	if events.OOMKills != 0 {
		return events
	}
	// If the launcher was killed, inspect the owned container before cleanup.
	receipt, err := os.ReadFile(cidFile)
	id := strings.TrimSpace(string(receipt))
	if err != nil || !validContainerID(id) {
		return events
	}
	ctx, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	if matches, err := smokeContainerMatches(ctx, binary, id, owner, artifact, smokeMatchExact); err != nil || !matches {
		return events
	}
	state, err := runOwnedCommand(ctx, exec.Command(binary, "container", "inspect", "--format", "{{.State.OOMKilled}}", id))
	events.OOMKilled = err == nil && strings.TrimSpace(string(state)) == "true"
	return events
}

func preparationFailure(stage string, events preparationlimits.Events, cause error) error {
	code, message := events.Failure()
	if code == "" {
		return nil
	}
	if cause == nil {
		cause = errors.New("verification failed under a resource cap")
	}
	return &ClassifiedError{
		Class: FailureConfiguration, Code: code, Stage: stage, Message: message,
		Err: diagnostics.At(stage, code, time.Now(), cause, slog.Uint64("pids_denied", events.PIDDenials),
			slog.Uint64("memory_oom_kills", events.OOMKills), slog.Bool("container_oom_killed", events.OOMKilled)),
	}
}

func logPreparationCPU(ctx context.Context, artifact Artifact, attempt, phase string, wall time.Duration, before, after preparationlimits.CPUCounters, units uint64, valid bool) {
	attrs := []slog.Attr{slog.String("event", "preparation_cpu_window"), slog.String("artifact_key", artifact.BuildKey),
		slog.Int64("artifact_generation", artifact.Generation), slog.String("materialization_attempt_id", diagnostics.ID(attempt)), slog.String("phase", phase), slog.Int64("wall_ms", wall.Milliseconds())}
	if delta, monotonic := after.Since(before); valid && monotonic {
		attrs = append(attrs, slog.Uint64("usage_usec", delta.Usage/units), slog.Uint64("nr_periods", delta.Periods),
			slog.Uint64("nr_throttled", delta.ThrottledPeriods), slog.Uint64("throttled_usec", delta.Throttled/units))
	} else {
		attrs = append(attrs, slog.String("status", "unknown"))
	}
	slog.LogAttrs(ctx, slog.LevelInfo, "Preparation CPU window", attrs...)
}
