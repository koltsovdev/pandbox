package mongodb

import (
	"context"
	"time"

	"github.com/koltsovdev/pandbox/internal/tools"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (s *Store) preparationArtifacts(ctx context.Context) ([]tools.Artifact, error) {
	cursor, err := s.database.Collection(ToolArtifactsCollection).Find(ctx, bson.M{"$or": bson.A{bson.M{"status": bson.M{"$in": bson.A{tools.ArtifactQueued, tools.ArtifactReserved, tools.ArtifactBuilding}}}, bson.M{"verification_requested": true}, bson.M{"capability_retry_next_attempt_at": bson.M{"$exists": true}}}})
	if err != nil {
		return nil, err
	}
	var artifacts []tools.Artifact
	if err := cursor.All(ctx, &artifacts); err != nil {
		return nil, err
	}
	return artifacts, nil
}

func artifactQueueState(a tools.Artifact, workerState string, now time.Time) string {
	switch {
	case a.Status == tools.ArtifactBuilding:
		return "active"
	case a.NextAttemptAt != nil && now.Before(*a.NextAttemptAt):
		return "retry"
	case a.Status == tools.ArtifactReserved || a.Stage == "dependency_check" && workerState == "blocked":
		return "blocked"
	case a.Status == tools.ArtifactQueued:
		return "queued"
	case a.VerificationRequested && (a.VerificationNextAttemptAt == nil || !now.Before(*a.VerificationNextAttemptAt)):
		return "queued"
	case a.CapabilityRetryNextAttemptAt != nil && !now.Before(*a.CapabilityRetryNextAttemptAt):
		return "queued"
	default:
		return "retry"
	}
}

func addPreparationArtifact(result *tools.PreparationStatus, a tools.Artifact, now time.Time) {
	state := artifactQueueState(a, result.WorkerState, now)
	if state == "active" {
		// Pre-upgrade claims still consume a slot even without a pool reservation.
		result.ActiveCount++
		job := tools.PreparationSlot{OperationID: a.BuildKey, WorkerID: a.Claimant, BuildKey: a.BuildKey, Generation: a.Generation, Kind: "build", Stage: a.Stage, StartedAt: a.UpdatedAt}
		if a.LeaseExpiresAt != nil {
			job.LeaseUntil = *a.LeaseExpiresAt
		}
		result.Jobs = append(result.Jobs, job)
		return
	}
	item := a.PreparationQueueItem()
	item.State = state
	if item.Stage == "" {
		item.Stage = "queued"
	}
	if a.Status != tools.ArtifactQueued && a.Status != tools.ArtifactReserved {
		item.Kind, item.Stage = "check", "verifying"
		item.RetryAt = a.VerificationNextAttemptAt
		if item.RetryAt == nil {
			item.RetryAt = a.CapabilityRetryNextAttemptAt
		}
	}
	addPreparationWait(result, item)
}

func addPreparationWait(result *tools.PreparationStatus, item tools.PreparationQueueItem) {
	result.Queue.Items = append(result.Queue.Items, item)
	switch item.State {
	case "retry":
		result.RetryCount++
	case "blocked":
		result.BlockedCount++
	case "queued":
		result.QueuedCount++
	}
}

func (s *Store) rankPreparationBuilds(ctx context.Context, result *tools.PreparationStatus) error {
	keys, rows := bson.A{}, map[string]int{}
	for i, item := range result.Queue.Items {
		if item.State == "queued" && item.BuildKey != "" && item.Kind != "check" {
			keys = append(keys, item.BuildKey)
			rows[item.BuildKey] = i
		}
	}
	if len(keys) == 0 || result.WorkerState != "ready" {
		return nil
	}
	filter := artifactClaimCandidates(result.ObservedAt)
	filter["status"], filter["_id"] = tools.ArtifactQueued, bson.M{"$in": keys}
	cursor, err := s.database.Collection(ToolArtifactsCollection).Find(ctx, filter, options.Find().SetSort(artifactClaimOrder).
		SetProjection(bson.M{"priority": 1, "created_at": 1}).SetLimit(preparationDisplayLimit))
	if err != nil {
		return err
	}
	var ranked []tools.Artifact
	if err := cursor.All(ctx, &ranked); err != nil {
		return err
	}
	position := 0
	for i, a := range ranked {
		if i == 0 || a.Priority != ranked[i-1].Priority || !a.CreatedAt.Equal(ranked[i-1].CreatedAt) {
			position = i + 1
		}
		result.Queue.Items[rows[a.BuildKey]].Position = position
	}
	return nil
}
