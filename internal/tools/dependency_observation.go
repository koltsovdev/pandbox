package tools

import (
	"context"
	"errors"
	"log/slog"
	"syscall"
	"time"

	"github.com/koltsovdev/pandbox/internal/diagnostics"
)

// Only preparation readiness supplies a tracker. Ordinary artifact builds use
// the same materializer without changing their failure or retry semantics.
type materializerStepKey struct{}
type dependencyStep string

const (
	builderProbe          = "builder"
	materializerProbe     = "materializer"
	probeConditionTimeout = 15 * time.Second
)

const (
	probePreflight   dependencyStep = "preflight"
	probeEngine      dependencyStep = "engine_inspect"
	probeCanarySetup dependencyStep = "canary_setup"
	probeBinding     dependencyStep = "builder_binding"
	probeCanary      dependencyStep = "canary_build"
	probeExporter    dependencyStep = "exporter_metadata"
	probeImport      dependencyStep = "local_import"
	probeInspect     dependencyStep = "image_inspect"
	probeVerify      dependencyStep = "image_verify"
	probeCleanup     dependencyStep = "import_cleanup"
	probeArtifact    dependencyStep = "artifact_build"
)

func markMaterializerStep(ctx context.Context, step dependencyStep) {
	if current, ok := ctx.Value(materializerStepKey{}).(*dependencyStep); ok {
		*current = step
	}
}

// Only typed, known causes may override the substep's safe fallback. Never
// copy classified Message or Details, which can contain command output.
func dependencyReason(step dependencyStep, err error) (FailureClass, string, string) {
	if errors.Is(err, errMachineOutputLimit) {
		return FailureInfrastructure, "docker_inspect_output_too_large", "Docker returned more inspection data than the builder can safely process."
	}
	if errors.Is(err, errManagedBuilderUnavailable) {
		return FailureInfrastructure, "managed_builder_unavailable", "The managed preparation builder is temporarily unavailable."
	}
	class := FailureInfrastructure
	var cause *ClassifiedError
	if errors.As(err, &cause) {
		switch cause.Class {
		case FailureConfiguration, FailureIntegrity, FailureCompatibility, FailureBuild:
			class = cause.Class
		}
		switch cause.Code {
		case "artifact_storage_full":
			return class, cause.Code, "Docker storage is full. Restore free space before retrying preparation."
		case "artifact_operation_denied":
			return class, cause.Code, "Docker denied the required local image operation."
		case "buildx_state_missing":
			return class, cause.Code, "The Buildx state directory is not configured."
		case "buildx_state_read_only":
			return class, cause.Code, "The Buildx state directory is not writable."
		case "local_builder_binding_invalid":
			return class, cause.Code, "The configured local builder could not be verified."
		case "local_builder_identity_changed":
			return class, cause.Code, "The verified builder changed during the readiness check."
		case "builder_inspect_unavailable", "builder_unavailable":
			return class, cause.Code, "The image builder could not be reached."
		case "buildx_driver_unsupported":
			return class, cause.Code, "The selected Buildx driver does not support local preparation."
		case "engine_unavailable", "engine_identity_missing":
			return class, cause.Code, "Docker did not confirm the Engine identity."
		case "artifact_engine_mismatch", "artifact_platform_mismatch":
			return class, cause.Code, "The selected Docker Engine or platform does not match the build configuration."
		case "artifact_inspect_invalid":
			return class, cause.Code, invalidArtifactInspectionMessage
		case "artifact_ownership_mismatch", "artifact_candidate_mismatch", "artifact_identity_mismatch":
			return class, cause.Code, "The local image did not match the expected identity."
		case "artifact_exporter_identity_mismatch":
			return class, cause.Code, "The local image did not match the identity reported by the exporter."
		case "build_dependency_unavailable", "registry_unavailable":
			return class, cause.Code, "A dependency of the local image builder is unavailable."
		case "registry_tls_failed":
			return class, cause.Code, "The build registry certificate could not be verified."
		case "registry_auth_failed":
			return class, cause.Code, "The build registry rejected the required credentials."
		case "builder_interrupted":
			return class, cause.Code, "The builder check exceeded its time limit or was interrupted."
		}
	}
	if errors.Is(err, syscall.ENOSPC) {
		return FailureInfrastructure, "builder_local_space_full", "The builder ran out of space while writing its working files."
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return FailureInfrastructure, "builder_interrupted", "The builder check exceeded its time limit or was interrupted."
	}
	switch step {
	case probePreflight:
		return class, "builder_preflight_failed", "The image builder readiness check failed."
	case probeEngine:
		return class, "materializer_engine_inspect_failed", "The local Docker Engine could not be inspected."
	case probeCanarySetup:
		return class, "materializer_canary_setup_failed", "The builder could not prepare its test image."
	case probeBinding:
		return class, "materializer_builder_binding_failed", "The local image builder binding could not be checked."
	case probeCanary:
		return class, "materializer_canary_build_failed", "The builder could not build or export its test image."
	case probeExporter:
		return class, "materializer_exporter_metadata_failed", "The local image exporter metadata could not be read or verified."
	case probeImport:
		return class, "materializer_import_failed", "The builder could not load its test image into Docker."
	case probeInspect:
		return class, "materializer_inspect_failed", "The builder could not inspect its test image in Docker."
	case probeVerify:
		return class, "materializer_verify_failed", "The builder could not verify its test image in Docker."
	case probeCleanup:
		return class, "materializer_cleanup_failed", "The builder could not clean up its test image import."
	default:
		return class, "local_materializer_probe_unknown", "The local image materialization check did not complete."
	}
}

func (w *Worker) dependencyCondition(err error, step dependencyStep, now time.Time, duration time.Duration) *WorkerCondition {
	result := &WorkerCondition{Identity: w.configurationFingerprint, Status: "ready", ObservedAt: now,
		ValidUntil: now.Add(probeConditionTimeout), probeStep: step, probeDurationMS: duration.Milliseconds()}
	if err != nil {
		result.Status = "blocked"
		result.Class, result.Code, result.Message = dependencyReason(step, err)
	}
	return result
}

// This is a measured readiness outcome, distinct from an error acquiring the
// probe lease or persisting the dependency retry.
type blockedDependency struct {
	*ClassifiedError
	probe     string
	condition *WorkerCondition
	cached    bool
}

func (err *blockedDependency) Unwrap() error { return err.ClassifiedError }

func blockedCondition(probe string, condition *WorkerCondition, cached bool) error {
	return &blockedDependency{
		ClassifiedError: &ClassifiedError{Class: condition.Class, Code: condition.Code, Stage: "dependency_check", Message: condition.Message},
		probe:           probe, condition: condition, cached: cached,
	}
}

func dependencyProbeAttrs(probe string, condition *WorkerCondition, cached bool) []slog.Attr {
	return []slog.Attr{
		slog.String("probe", probe), slog.String("probe_step", diagnostics.ID(string(condition.probeStep))),
		slog.Int64("probe_duration_ms", condition.probeDurationMS), slog.Bool("cached", cached),
	}
}

func (w *Worker) observeDependency(ctx context.Context, probe string, previous, current *WorkerCondition) {
	if current.Status == "blocked" {
		if previous == nil || previous.Status != current.Status || previous.Code != current.Code ||
			previous.Class != current.Class || previous.probeStep != current.probeStep {
			logDependencyCondition(ctx, slog.LevelWarn, w.id, probe, "blocked", current, false)
		}
	} else if previous != nil && previous.Status != "ready" {
		logDependencyCondition(ctx, slog.LevelInfo, w.id, probe, "recovered", current, false)
	}
}

func logDependencyCondition(ctx context.Context, level slog.Level, worker, probe, outcome string, condition *WorkerCondition, cached bool) {
	attrs := []slog.Attr{
		slog.String("event", "tool_preparation_dependency"), slog.String("worker_id", diagnostics.ID(worker)),
		slog.String("outcome", outcome), slog.String("reason_code", diagnostics.ID(condition.Code)),
		slog.String("failure_class", diagnostics.ID(string(condition.Class))),
	}
	if outcome == "blocked" {
		attrs = append(attrs, slog.String("failure_message", condition.Message))
	}
	attrs = append(attrs, dependencyProbeAttrs(probe, condition, cached)...)
	slog.LogAttrs(ctx, level, "Tool preparation dependency condition", attrs...)
}
