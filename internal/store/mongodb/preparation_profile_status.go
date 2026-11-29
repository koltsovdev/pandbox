package mongodb

import (
	"context"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/tools"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Workspace references are counted by artifact; only eligible profile-owned
// input freezing and candidate confirmation add their own queue entries.
type profileQueueProjection struct {
	result *tools.PreparationStatus
	active map[string]bool
	now    time.Time
	config tools.ServiceConfig
}

func (s *Store) addProfilePreparationStatus(ctx context.Context, projection profileQueueProjection) error {
	profiles, err := s.ListDesiredEnvironmentProfiles(ctx)
	if err != nil {
		return err
	}
	catalogs, err := s.preparationInputCatalogs(ctx, profiles, projection.config)
	if err != nil {
		return err
	}
	ready, err := s.readyProfileWorkspaces(ctx, profiles)
	if err != nil {
		return err
	}
	for _, profile := range profiles {
		projection.add(profile, catalogs, ready)
	}
	return nil
}

func pendingProfileWorkspaceKey(profile environment.Profile) string {
	if profile.Desired == nil || profile.Ready != nil && profile.Ready.EnvironmentFingerprint == profile.Desired.EnvironmentFingerprint {
		return ""
	}
	return profile.Desired.WorkspaceBuildKey
}

func (s *Store) readyProfileWorkspaces(ctx context.Context, profiles []environment.Profile) (map[string]artifact.Ref, error) {
	keys := bson.A{}
	for _, profile := range profiles {
		if key := pendingProfileWorkspaceKey(profile); key != "" {
			keys = append(keys, key)
		}
	}
	ready := map[string]artifact.Ref{}
	if len(keys) == 0 {
		return ready, nil
	}
	cursor, err := s.database.Collection(ToolArtifactsCollection).Find(ctx, bson.M{"_id": bson.M{"$in": keys}, "status": tools.ArtifactReady},
		options.Find().SetProjection(bson.M{"local_image": 1, "generation": 1}))
	if err != nil {
		return nil, err
	}
	var artifacts []tools.Artifact
	if err := cursor.All(ctx, &artifacts); err != nil {
		return nil, err
	}
	for _, a := range artifacts {
		ready[a.BuildKey] = artifact.Ref{BuildKey: a.BuildKey, LocalImage: a.LocalImage, Generation: a.Generation}
	}
	return ready, nil
}

func (p profileQueueProjection) add(profile environment.Profile, catalogs map[string]tools.ComponentCatalog, ready map[string]artifact.Ref) {
	if p.active[profile.ID] || profile.CandidateReady(p.now) {
		return
	}
	work := profile.Work
	workspace, candidatePending := ready[pendingProfileWorkspaceKey(profile)]
	confirmation := false
	if candidatePending && work != nil && work.IsSandboxConfirmation() && profile.Desired.EnvironmentFingerprint != "" {
		probe := environment.ProbeRequest{Fingerprint: profile.Desired.EnvironmentFingerprint, Artifact: workspace}
		confirmation = work.Target == probe.Target()
	}
	if work != nil && work.Phase == "running" && p.now.Before(work.LeaseUntil) &&
		(!work.IsSandboxConfirmation() || confirmation && p.now.Before(work.Deadline)) {
		p.result.ActiveCount++
		p.result.Jobs = append(p.result.Jobs, tools.PreparationSlot{OperationID: profile.ID, WorkerID: work.Claimant, ProfileID: profile.ID, Generation: work.Fence, Kind: "profile", Stage: work.Stage, StartedAt: work.StageStartedAt, LeaseUntil: work.LeaseUntil})
		return
	}
	initialPending := profile.Desired == nil && profilePreparationInputsReady(profile, catalogs, p.config, p.now)
	if !initialPending && !candidatePending && (work == nil || work.Phase == "idle" || work.Stage != "freezing_inputs") {
		return
	}
	item := tools.PreparationQueueItem{ProfileID: profile.ID, Kind: "check", Stage: "freezing_inputs",
		State: profileQueueState(profile, candidatePending, confirmation, p.now)}
	if candidatePending {
		item.Stage = environment.StageSandboxConfirmation
	}
	if item.State == "retry" && work != nil {
		item.RetryAt = work.NextAttemptAt
	}
	addPreparationWait(p.result, item)
}

func profileQueueState(profile environment.Profile, candidatePending, confirmation bool, now time.Time) string {
	work := profile.Work
	if work == nil {
		return "queued"
	}
	legacyServicePending := candidatePending && len(profile.Desired.Services) > 0
	freezing := work.Stage == "freezing_inputs" && !legacyServicePending && (!candidatePending || work.Phase != "idle")
	legacyService := legacyServicePending && work.Stage == "service_images" && work.Target == profile.Desired.EnvironmentFingerprint
	if !confirmation && !freezing && !legacyService {
		return "queued"
	}
	busy := confirmation && work.Phase == "retry_wait" && work.ReasonCode == environment.ProbeBusyCode
	exhausted := work.Attempts >= tools.ArtifactMaxAttempts && !busy
	if !profile.RetryRequested && (work.Phase == "failed" || work.Phase == "idle" || !now.Before(work.Deadline) || exhausted) {
		return "blocked"
	}
	if work.NextAttemptAt != nil && now.Before(*work.NextAttemptAt) && !profile.RetryRequested {
		return "retry"
	}
	return "queued"
}
