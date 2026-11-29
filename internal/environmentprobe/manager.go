package environmentprobe

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/koltsovdev/pandbox/internal/diagnostics"
	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/preparationlimits"
	appRuntime "github.com/koltsovdev/pandbox/internal/runtime"
	"github.com/koltsovdev/pandbox/internal/session"
	"github.com/koltsovdev/pandbox/internal/tools"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type Store interface {
	EnvironmentProfile(context.Context, string, string) (environment.Profile, error)
	Artifact(context.Context, string) (tools.Artifact, error)
	MiseRegistry(context.Context) (tools.MiseRegistryState, error)
	ConfirmArtifact(context.Context, artifact.Ref) (tools.ConfirmOutcome, error)
	CompleteEnvironmentResolutionCAS(context.Context, string, int64, string, environment.Resolution, time.Time) (bool, error)
}

type Sessions interface {
	ReconcileEnvironmentProbeCleanup(context.Context, session.EnvironmentProbeScope) (bool, error)
	CreateEnvironmentProbe(context.Context, environment.Profile, environment.Resolution, string) (session.Record, error)
	DeleteEnvironmentProbe(context.Context, string) error
}

type Manager struct {
	Scope    session.EnvironmentProbeScope
	Store    Store
	Sessions Sessions
	Runtime  appRuntime.AgentRuntime
	Logger   *slog.Logger

	mu sync.Mutex
}

func (m *Manager) Confirm(ctx context.Context, req environment.ProbeRequest) (result environment.ProbeResult) {
	if !m.mu.TryLock() {
		return busy()
	}
	defer m.mu.Unlock()

	var err error
	var record session.Record
	var resourceEvents preparationlimits.Events
	stage := "read_profile"
	defer func() {
		if result.Published {
			return
		}
		code := result.Code
		if result.Stale {
			code = "sandbox_confirmation_superseded"
		}
		attrs := []slog.Attr{
			slog.String("event", "environment_confirmation_rejected"),
			slog.String("profile_id", req.ProfileID), slog.Int64("profile_revision", req.Revision),
			slog.Int64("artifact_generation", req.Artifact.Generation), slog.String("sandbox_id", result.SessionID),
			slog.String("stage", stage), slog.String("reason_code", code),
			slog.Bool("retryable", result.Retryable),
		}
		if code, _ := resourceEvents.Failure(); code != "" {
			attrs = append(attrs, slog.Uint64("pids_denied", resourceEvents.PIDDenials),
				slog.Uint64("memory_oom_kills", resourceEvents.OOMKills), slog.Bool("container_oom_killed", resourceEvents.OOMKilled))
		}
		if stage == "create_and_prepare" && record.ID != "" {
			attrs = append(attrs, slog.String("sandbox_status", string(record.Status)),
				slog.String("provision_step", string(record.Lifecycle.Provision.Step)), slog.Bool("work_ready", record.IsReadyForWork()))
			if preparation := record.Lifecycle.ProjectPreparation; preparation != nil {
				attrs = append(attrs, slog.String("project_state", diagnostics.ID(preparation.State)),
					slog.Bool("project_feature_available", preparation.FeatureAvailable),
					slog.Bool("project_context_confirmed", preparation.ContextConfirmed))
			}
		}
		m.Logger.LogAttrs(ctx, slog.LevelWarn, "Environment confirmation rejected", append(attrs, diagnostics.ErrorAttrs(err)...)...)
	}()
	profile, err := m.Store.EnvironmentProfile(ctx, req.OwnerID, req.ProfileID)
	if errors.Is(err, environment.ErrProfileNotFound) {
		return obsolete()
	}
	if err != nil {
		return preflightUnavailable(err)
	}
	stage = "bind_candidate"
	now := time.Now().UTC()
	work := profile.Work
	if profile.Revision != req.Revision || profile.OwnerID != req.OwnerID || profile.Desired == nil ||
		profile.Desired.EnvironmentFingerprint != req.Fingerprint || req.Artifact.Generation <= 0 ||
		work == nil || !work.IsSandboxConfirmation() || work.Target != req.Target() ||
		work.Phase != "running" || work.Fence != req.Fence || work.Claimant != req.Claimant ||
		!now.Before(work.LeaseUntil) || !now.Before(work.Deadline) {
		return obsolete()
	}
	a, err := m.Store.Artifact(ctx, req.Artifact.BuildKey)
	if errors.Is(err, session.ErrToolUnavailable) {
		return obsolete()
	}
	if err != nil {
		return preflightUnavailable(err)
	}
	candidate, err := tools.BindEnvironmentProbe(req, *profile.Desired, a)
	if err != nil {
		return obsolete()
	}

	stage = "probe_preflight"
	active, err := m.Sessions.ReconcileEnvironmentProbeCleanup(ctx, m.Scope)
	if active {
		if err != nil {
			stage = "probe_cleanup"
		}
		return busy()
	}
	if err != nil {
		return preflightUnavailable(err)
	}
	commands, err := miseCommands(ctx, m.Store, candidate.Tools)
	if err != nil {
		result := preflightUnavailable(err)
		if errors.Is(err, tools.ErrCatalogUnavailable) {
			result.Retryable = true
		}
		return result
	}
	key, err := m.Scope.NewKey()
	if err != nil {
		return unavailable()
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 12*time.Second)
		defer cancel()
		if err := m.Sessions.DeleteEnvironmentProbe(cleanupCtx, key); err != nil {
			result.Retryable = false
			m.Logger.Warn("Environment confirmation sandbox deletion was not accepted", "profile_id", req.ProfileID, "idempotency_key", key, "error", err)
		}
	}()
	probeDeadline := minTime(work.Deadline, work.LeaseUntil.Add(-12*time.Second))
	probeCtx, cancelProbe := context.WithDeadline(ctx, probeDeadline)
	defer cancelProbe()
	stage = "create_and_prepare"
	record, err = m.Sessions.CreateEnvironmentProbe(probeCtx, profile, candidate, key)
	defer func() { result.SessionID = record.ID }()
	if err != nil || !record.IsReadyForWork() {
		if result, events := m.resourceFailure(ctx, record, preparationlimits.Events{}, true); result.Code != "" {
			resourceEvents = events
			return result
		}
		if ctx.Err() != nil || probeCtx.Err() != nil {
			return unavailable()
		}
		if record.Status == session.StateFailed {
			if record.Lifecycle.Provision.FailedStep == session.StepMaterializeWorkspace {
				return environment.ProbeResult{Code: "sandbox_materialization_failed", Reason: "The temporary sandbox could not materialize workspace files."}
			}
			return environment.ProbeResult{Code: "sandbox_provisioning_failed", Reason: "The temporary sandbox failed during provisioning."}
		}
		if preparation := record.Lifecycle.ProjectPreparation; preparation != nil &&
			(preparation.State == "failed" || preparation.State == "canceled") {
			return environment.ProbeResult{Code: "sandbox_project_preparation_failed", Reason: "The temporary sandbox could not finish workspace preparation."}
		}
		return unavailable()
	}
	stage = "workspace_checks"
	before, observed := m.observeResourceEvents(probeCtx, record)
	result, err = runChecks(probeCtx, m.Runtime, record, commands)
	if result.Code != "" {
		if limited, events := m.resourceFailure(ctx, record, before, observed); limited.Code != "" {
			resourceEvents = events
			return limited
		}
		return result
	}
	if err = probeCtx.Err(); err != nil {
		return unavailable()
	}
	stage = "confirm_artifact"
	confirmation, err := m.Store.ConfirmArtifact(probeCtx, req.Artifact)
	if err != nil {
		return unavailable()
	}
	if confirmation != tools.ArtifactConfirmed {
		return obsolete()
	}
	stage = "publish"
	published, err := m.Store.CompleteEnvironmentResolutionCAS(probeCtx, req.ProfileID, req.Revision, req.Fingerprint, candidate, time.Now().UTC())
	if err != nil {
		return unavailable()
	}
	return environment.ProbeResult{Published: published, Stale: !published}
}

func (m *Manager) observeResourceEvents(ctx context.Context, record session.Record) (preparationlimits.Events, bool) {
	reader, ok := m.Runtime.(interface {
		PreparationResourceEvents(context.Context, appRuntime.Sandbox) (preparationlimits.Events, error)
	})
	if !ok || record.ContainerID == "" {
		return preparationlimits.Events{}, false
	}
	ctx, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	events, err := reader.PreparationResourceEvents(ctx, record.RuntimeIdentity())
	return events, err == nil
}

func (m *Manager) resourceFailure(ctx context.Context, record session.Record, before preparationlimits.Events, observed bool) (environment.ProbeResult, preparationlimits.Events) {
	after, ok := m.observeResourceEvents(ctx, record)
	if !ok {
		return environment.ProbeResult{}, preparationlimits.Events{}
	}
	var events preparationlimits.Events
	if observed {
		events = after.Since(before)
	}
	events.OOMKilled = after.OOMKilled
	code, reason := events.Failure()
	return environment.ProbeResult{Code: code, Reason: reason}, events
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func obsolete() environment.ProbeResult {
	return environment.ProbeResult{Stale: true}
}

func unavailable() environment.ProbeResult {
	return environment.ProbeResult{Code: "sandbox_confirmation_unavailable", Reason: "The temporary sandbox could not be confirmed. Retry to run another check."}
}

func preflightUnavailable(err error) environment.ProbeResult {
	result := unavailable()
	result.Retryable = errors.Is(err, context.DeadlineExceeded) || mongo.IsTimeout(err) || mongo.IsNetworkError(err)
	return result
}

func busy() environment.ProbeResult {
	return environment.ProbeResult{Code: environment.ProbeBusyCode, Retryable: true, Reason: "Another temporary sandbox is still active."}
}
