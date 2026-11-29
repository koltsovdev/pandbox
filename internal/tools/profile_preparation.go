package tools

import (
	"encoding/json"
	"sort"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/koltsovdev/pandbox/internal/environment"
)

// ProjectProfilePreparation consumes already-batched facts. Shared workspace
// artifacts exclude service bindings: validate the workspace key and immutable
// input identity, keeping the requesting profile's own fingerprint as its fence.
func ProjectProfilePreparation(profile environment.Profile, artifact *Artifact, catalogs map[string]ComponentCatalog, state WorkerState, now time.Time) (result environment.Profile) {
	defer func() { result = result.PublicAt(now) }()
	p := &environment.Preparation{ProfileRevision: profile.Revision, State: "queued", Stage: "resolving_versions", MaxAttempts: ArtifactMaxAttempts, ObservedAt: now, CatalogGenerations: map[string]int64{}}
	profile.Preparation = p
	fingerprint := ""
	if profile.Desired != nil {
		fingerprint = profile.Desired.EnvironmentFingerprint
		p.DesiredFingerprint = fingerprint
	}
	identity := []any{profile.ID, profile.Revision, fingerprint}
	dependencies := []string{}
	for key := range catalogs {
		dependencies = append(dependencies, key)
	}
	sort.Strings(dependencies)
	for _, key := range dependencies {
		c := catalogs[key]
		identity = append(identity, key, c.Refresh.Generation)
	}
	if artifact != nil {
		identity = append(identity, artifact.BuildKey, artifact.Generation, artifact.CycleStartedAt)
	}
	if profile.Work != nil {
		identity = append(identity, profile.Work.Fence)
	}
	encoded, _ := json.Marshal(identity)
	p.Identity = sha256Hex(encoded)
	if profile.CandidateReady(now) && (artifact == nil || artifact.Status == ArtifactReady) {
		p.State = "ready"
		p.Stage = "ready"
		return profile
	}
	if artifact != nil && artifact.Status != ArtifactReady && profile.Ready != nil && artifact.BuildKey == profile.Ready.WorkspaceBuildKey {
		profile.Ready = nil
	}
	// Expired Latest must resolve again before a previously ready artifact can
	// imply current preparation, even when the workspace bytes happen to match.
	// Preparation describes the target: a pending candidate, else the live definition.
	definition := profile.TargetDefinition()
	unresolved := profile.Desired == nil || definition.HasLatest() && !now.Before(profile.Desired.ValidUntil)
	selectors := map[string]environment.Selector{}
	for _, item := range definition.Tools {
		selectors["tools:"+item.ID] = item.Selector
	}
	for _, item := range definition.Services {
		selectors["services:"+item.ID] = item.Selector
	}
	if item := definition.Browser; item != nil {
		selectors["browser:"+item.ID] = item.Selector
	}
	// A profile can wait for several catalogs. Pick its reported dependency
	// deterministically, with failures first and the latest cooldown among
	// failures, so an accepted Retry can schedule every failed dependency.
	var pending *CatalogRefresh
	priority := func(phase string) int {
		switch phase {
		case CatalogFailed:
			return 4
		case CatalogRetryWait:
			return 3
		case CatalogRunning:
			return 2
		default:
			return 1
		}
	}
	if unresolved {
		for _, key := range dependencies {
			c := catalogs[key]
			if _, _, err := ResolveComponentSelector(c, selectors[key], now); err == nil {
				continue
			}
			refresh := c.ForSelector(selectors[key]).Refresh
			if refresh.Phase == CatalogFailed {
				p.CatalogGenerations[key] = refresh.Generation
			}
			laterCooldown := pending != nil && refresh.Phase == CatalogFailed && pending.Phase == CatalogFailed && refresh.RetryAt() != nil && (pending.RetryAt() == nil || refresh.RetryAt().After(*pending.RetryAt()))
			if pending == nil || priority(refresh.Phase) > priority(pending.Phase) || laterCooldown {
				pending = &refresh
			}
		}
	}
	if pending != nil {
		p.MaxAttempts = DefaultCatalogRetryPolicy().MaxFailures
		// Claims count page chunks, whereas the retry budget counts failed
		// discovery attempts. A resumed multi-page scan is still one attempt.
		p.Attempt = pending.Failures
		if pending.Phase == CatalogRunning || pending.Phase == CatalogQueued && pending.Attempts > 0 {
			p.Attempt++
		}
		p.ProgressRevision = pending.Fence
		if !pending.StartedAt.IsZero() {
			p.StageStartedAt = &pending.StartedAt
		}
		lastProgress := pending.ServedAt
		if pending.Failure != nil {
			p.ReasonCode = pending.Failure.Code
			p.Reason = pending.Failure.Message
			if pending.Failure.OccurredAt.After(lastProgress) {
				lastProgress = pending.Failure.OccurredAt
			}
		}
		if !lastProgress.IsZero() {
			p.LastProgressAt = &lastProgress
		}
		p.NextAttemptAt = pending.NextAttemptAt
		if pending.Phase == CatalogRunning || pending.Phase == CatalogRetryWait || pending.Phase == CatalogQueued && !pending.StartedAt.IsZero() {
			profile.Status, profile.Failure = "preparing", ""
		}
		switch pending.Phase {
		case CatalogFailed:
			p.State = "failed"
			p.RetryAvailableAt = pending.RetryAt()
			p.CanRetry = !profile.RetryRequested && (pending.RetryAt() == nil || !now.Before(*pending.RetryAt()))
			profile.Status = "failed"
			return profile
		case CatalogRetryWait:
			p.State = "retry_wait"
		case CatalogRunning:
			p.State = "running"
			if pending.LeaseUntil == nil || !now.Before(*pending.LeaseUntil) {
				p.State = "unknown"
				p.ReasonCode = "catalog_lease_expired"
				p.Reason = "The worker is resuming version discovery after an expired claim."
			}
		}
	}
	if work := profile.Work; work != nil && work.Phase != "idle" && matchesProfileWork(*work, unresolved, fingerprint, artifact) {
		p.State = work.Phase
		p.WorkFence = work.Fence
		p.Stage = work.Stage
		if work.IsSandboxConfirmation() {
			p.Stage = environment.StageSandboxConfirmation
			p.ArtifactGeneration = artifact.Generation
		}
		p.StageStartedAt = &work.StageStartedAt
		p.LastProgressAt = &work.UpdatedAt
		p.ProgressRevision = work.Fence
		p.Attempt = work.Attempts
		p.Reason = work.Reason
		p.ReasonCode = work.ReasonCode
		p.NextAttemptAt = work.NextAttemptAt
		if work.Phase == "failed" {
			profile.Status = "failed"
			available := work.UpdatedAt.Add(ArtifactRetryCooldown)
			p.RetryAvailableAt = &available
			p.CanRetry = !profile.RetryRequested && !now.Before(available)
		}
		if work.Phase == "running" && (state.HeartbeatAt.IsZero() || now.Sub(state.HeartbeatAt) > 30*time.Second || !now.Before(work.LeaseUntil)) {
			p.State = "unknown"
			p.ReasonCode = "worker_unavailable"
			p.Reason = "The builder is not responding; checking preparation state."
		}
		return profile
	}
	if profile.Status == "failed" && profile.Failure != "" && (unresolved || artifact != nil && artifact.Status == ArtifactReady) {
		p.State = "failed"
		p.Stage = "resolving_versions"
		if !unresolved {
			p.Stage = "service_images"
		}
		p.ReasonCode = "profile_preparation_failed"
		if profile.Failure == codexPlainTUIUnverified {
			p.Stage = "capability_probe"
			p.ReasonCode = "codex_plain_tui_unverified"
		}
		p.Reason = profile.Failure
		available := profile.UpdatedAt.Add(ArtifactRetryCooldown)
		p.RetryAvailableAt = &available
		p.CanRetry = !profile.RetryRequested && !now.Before(available)
		return profile
	}
	if unresolved {
		if p.State == "queued" {
			p.Stage = "resolving_versions"
		}
		if state.HeartbeatAt.IsZero() || now.Sub(state.HeartbeatAt) > 30*time.Second {
			p.State = "unknown"
			p.ReasonCode = "worker_unavailable"
			p.Reason = "The builder is not responding; checking preparation state."
		}
		return profile
	}
	if artifact == nil {
		p.Stage = "queued"
		return profile
	}
	desired := profile.Desired
	workspace := ""
	var err error
	if artifact.Environment != nil {
		workspace, _, err = artifact.Environment.Identity()
	}
	if artifact.Kind != ArtifactWorkspaceEnvironment || artifact.Environment == nil || err != nil || workspace != desired.WorkspaceBuildKey || artifact.BuildKey != desired.WorkspaceBuildKey || artifact.Platform != desired.Platform || artifact.BuildInputDigest != desired.BuildInputDigest {
		p.State = "unknown"
		p.Stage = "queued"
		p.ReasonCode = "artifact_identity_mismatch"
		p.Reason = "Current environment preparation could not be confirmed."
		return profile
	}
	p.ArtifactGeneration = artifact.Generation
	p.Attempt = artifact.ExecutionAttempts
	p.InfrastructureRetries = artifact.InfrastructureRetries
	p.NextAttemptAt = artifact.NextAttemptAt
	p.Stage = artifact.Stage
	if artifact.Progress != nil {
		p.Stage = artifact.Progress.Stage
		p.StageStartedAt = &artifact.Progress.StageStartedAt
		p.LastProgressAt = &artifact.Progress.LastProgressAt
		p.ProgressRevision = artifact.Progress.Revision
	}
	if artifact.LastFailure != nil {
		p.ReasonCode = artifact.LastFailure.Code
		p.Reason = artifact.LastFailure.Message
	}
	if artifact.Status != ArtifactReady && artifact.Status != ArtifactFailed && profile.Status == "failed" {
		// An automatic or manual retry requeued the failed candidate.
		profile.Status, profile.Failure = "preparing", ""
	}
	switch artifact.Status {
	case ArtifactReady:
		p.State = "queued"
		p.Stage = "service_images"
	case ArtifactFailed:
		p.State = "failed"
		p.Stage = "failed"
		profile.Status = "failed"
		cooldown := artifact.UpdatedAt.Add(ArtifactRetryCooldown)
		p.RetryAvailableAt = &cooldown
		p.CanRetry = !profile.RetryRequested && !artifact.CleanupPending && !now.Before(cooldown)
		if next, scheduled := ArtifactAutoRetryAt(*artifact); scheduled && !profile.RetryRequested {
			p.NextAttemptAt = &next
		}
	case ArtifactBuilding:
		p.State = "running"
		if artifact.LeaseExpiresAt == nil || !now.Before(*artifact.LeaseExpiresAt) {
			p.State = "unknown"
			p.ReasonCode = "artifact_lease_expired"
			p.Reason = "The builder is resuming preparation after an expired claim."
		}
	case ArtifactQueued, ArtifactReserved:
		p.State = "queued"
		if artifact.NextAttemptAt != nil {
			p.State = "retry_wait"
		}
		if artifact.Stage == "dependency_check" {
			p.State = "blocked"
		}
	}
	if p.State != "failed" && (state.HeartbeatAt.IsZero() || now.Sub(state.HeartbeatAt) > 30*time.Second) {
		p.State = "unknown"
		p.ReasonCode = "worker_unavailable"
		p.Reason = "The builder is not responding; checking preparation state."
	}
	return profile
}

func matchesProfileWork(work environment.PreparationWork, unresolved bool, fingerprint string, a *Artifact) bool {
	if work.Stage == "freezing_inputs" {
		return unresolved
	}
	if fingerprint == "" || a == nil || a.Status != ArtifactReady {
		return false
	}
	if work.IsSandboxConfirmation() {
		request := environment.ProbeRequest{
			Fingerprint: fingerprint,
			Artifact:    artifact.Ref{BuildKey: a.BuildKey, LocalImage: a.LocalImage, Generation: a.Generation},
		}
		return work.Target == request.Target()
	}
	return work.Stage == "service_images" && work.Target == fingerprint
}
