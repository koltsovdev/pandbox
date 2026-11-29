package mongodb

import (
	"context"
	"errors"
	"time"

	"github.com/koltsovdev/pandbox/internal/tools"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func artifactClaimFilter(a tools.Artifact, now time.Time) bson.M {
	return bson.M{"_id": a.BuildKey, "claimant": a.Claimant, "generation": a.Generation, "status": tools.ArtifactBuilding, "lease_expires_at": bson.M{"$gt": now}}
}
func (s *Store) StartArtifactExecution(ctx context.Context, a tools.Artifact, now time.Time) (tools.Artifact, bool, error) {
	if err := s.checkMutation(); err != nil {
		return a, false, err
	}
	filter := artifactClaimFilter(a, now)
	filter["execution_attempts"] = a.ExecutionAttempts
	filter["cycle_deadline"] = bson.M{"$gt": now}
	if a.ExecutionAttempts >= tools.ArtifactMaxAttempts {
		return a, false, nil
	}
	var updated tools.Artifact
	err := s.database.Collection(ToolArtifactsCollection).FindOneAndUpdate(ctx, filter, bson.M{"$inc": bson.M{"execution_attempts": 1}, "$set": bson.M{"updated_at": now}}, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&updated)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return a, false, nil
	}
	if err != nil {
		stored, readErr := s.Artifact(ctx, a.BuildKey)
		if readErr == nil && stored.Generation == a.Generation && stored.Claimant == a.Claimant && stored.ExecutionAttempts == a.ExecutionAttempts+1 && stored.Status == tools.ArtifactBuilding && stored.LeaseExpiresAt != nil && now.Before(*stored.LeaseExpiresAt) {
			return stored, true, nil
		}
	}
	return updated, err == nil, err
}
func (s *Store) DeferArtifactDependency(ctx context.Context, a tools.Artifact, failure tools.Failure, now time.Time) (bool, error) {
	if err := s.checkMutation(); err != nil {
		return false, err
	}
	if !now.Before(a.CycleDeadline) || a.ExecutionAttempts >= tools.ArtifactMaxAttempts || failure.Class == tools.FailureConfiguration {
		return s.RecordArtifactFailure(ctx, a.BuildKey, a.Claimant, a.Generation, failure)
	}
	checks := a.DependencyChecks + 1
	delay := time.Second * time.Duration(1<<minInt64(checks, 5))
	if delay > 30*time.Second {
		delay = 30 * time.Second
	}
	failure.OccurredAt = now
	next := now.Add(delay)
	if next.After(a.CycleDeadline) {
		next = a.CycleDeadline
	}
	result, err := s.database.Collection(ToolArtifactsCollection).UpdateOne(ctx, artifactClaimFilter(a, now), bson.M{
		"$set": bson.M{"status": tools.ArtifactQueued, "stage": "dependency_check", "dependency_checks": checks, "next_attempt_at": next, "last_failure": failure, "failure": failure.Message, "updated_at": now, "progress.stage": "dependency_check", "progress.stage_started_at": now, "progress.last_progress_at": now},
		"$inc": bson.M{"progress.revision": 1}, "$unset": bson.M{"claimant": "", "lease_expires_at": ""},
	})
	return err == nil && result.MatchedCount == 1, err
}

// DeferArtifactMaterialization releases only the claim. A verified drained
// attempt returns to ordinary admission on a separate preparation turn.
func (s *Store) DeferArtifactMaterialization(ctx context.Context, a tools.Artifact, drained bool, now time.Time) (bool, error) {
	if err := s.checkMutation(); err != nil {
		return false, err
	}
	if !a.Attempt.ResumesWithoutNewSolve() || !now.Before(a.CycleDeadline) {
		return false, nil
	}
	filter := artifactClaimFilter(a, now)
	filter["attempt.id"], filter["attempt.dispatched"] = a.Attempt.ID, true
	filter["cycle_deadline"] = a.CycleDeadline
	stage := "retry_wait"
	set := bson.M{"status": tools.ArtifactQueued, "updated_at": now, "progress.stage_started_at": now, "progress.last_progress_at": now}
	unset := bson.M{"claimant": "", "lease_expires_at": ""}
	if drained {
		if a.Attempt.BuilderContainerID == "" {
			return false, nil
		}
		filter["attempt.builder_container_id"] = a.Attempt.BuilderContainerID
		filter["attempt.finished"] = bson.M{"$ne": true}
		filter["attempt.output"], filter["attempt.candidate"] = bson.M{"$exists": false}, bson.M{"$exists": false}
		stage = "queued"
		unset["attempt"], unset["next_attempt_at"] = "", ""
	} else {
		next := now.Add(5 * time.Second)
		if next.After(a.CycleDeadline) {
			next = a.CycleDeadline
		}
		set["next_attempt_at"] = next
	}
	set["stage"], set["progress.stage"] = stage, stage
	result, err := s.database.Collection(ToolArtifactsCollection).UpdateOne(ctx, filter, bson.M{
		"$set": set, "$unset": unset, "$inc": bson.M{"progress.revision": 1},
	})
	return err == nil && result.MatchedCount == 1, err
}
