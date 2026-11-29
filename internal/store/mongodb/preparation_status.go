package mongodb

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/koltsovdev/pandbox/internal/config"
	"github.com/koltsovdev/pandbox/internal/tools"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

const preparationDisplayLimit = config.ToolArtifactQueue

func (s *Store) PreparationStatus(ctx context.Context) (tools.PreparationStatus, error) {
	return s.PreparationStatusForCatalog(ctx, tools.ServiceConfig{})
}

func (s *Store) PreparationStatusForCatalog(ctx context.Context, config tools.ServiceConfig) (tools.PreparationStatus, error) {
	now := time.Now().UTC()
	pool, err := s.readPreparationPool(ctx)
	if err != nil {
		return tools.PreparationStatus{}, err
	}
	result := tools.PreparationStatus{ConfiguredConcurrency: tools.PreparationConcurrency, EffectiveConcurrency: pool.Effective, ConfiguredRevision: pool.ConfiguredRevision, EffectiveRevision: pool.EffectiveRevision, Revision: pool.Revision, ObservedAt: now, WorkerState: "ready"}
	result.Queue = &tools.PreparationQueue{Items: []tools.PreparationQueueItem{}}
	var state tools.WorkerState
	err = s.database.Collection(ToolWorkerStateCollection).FindOne(ctx, bson.M{"_id": tools.WorkerStateID}).Decode(&state)
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return result, err
	}
	applyPreparationWorkerHealth(&result, pool, state, now)
	jobs, activeKeys, activeProfiles := activePreparationReservations(pool, now)
	result.Jobs, result.ActiveCount = jobs, len(jobs)
	artifacts, err := s.preparationArtifacts(ctx)
	if err != nil {
		return result, err
	}
	byKey := make(map[string]tools.Artifact, len(artifacts))
	for _, a := range artifacts {
		byKey[a.BuildKey] = a
		if !activeKeys[a.BuildKey] {
			addPreparationArtifact(&result, a, now)
		}
	}
	if err := s.addProfilePreparationStatus(ctx, profileQueueProjection{result: &result, active: activeProfiles, now: now, config: config}); err != nil {
		return result, err
	}
	if err := s.rankPreparationBuilds(ctx, &result); err != nil {
		return result, err
	}
	for _, slot := range result.Jobs {
		item := tools.PreparationQueueItem{Kind: "check"}
		if a, ok := byKey[slot.BuildKey]; ok && (slot.Kind != "build" || a.Generation == slot.Generation) {
			item = a.PreparationQueueItem()
		}
		if slot.Kind != "build" {
			item.Kind = "check"
		}
		item.BuildKey, item.ProfileID = slot.BuildKey, slot.ProfileID
		item.State, item.Stage = "active", slot.Stage
		if !slot.StartedAt.IsZero() {
			item.StartedAt = &slot.StartedAt
		}
		item.RetryAt = nil
		if !now.Before(slot.LeaseUntil) && slot.Kind == "build" {
			item.Stage = "recovering"
		}
		result.Queue.Items = append(result.Queue.Items, item)
	}
	order := func(item tools.PreparationQueueItem) int {
		if item.State == "active" {
			return 0
		}
		if item.Position != 0 {
			return item.Position
		}
		return preparationDisplayLimit + 1
	}
	items := result.Queue.Items
	sort.SliceStable(items, func(i, j int) bool {
		a, b := items[i], items[j]
		if order(a) != order(b) {
			return order(a) < order(b)
		}
		return a.BuildKey+a.ProfileID < b.BuildKey+b.ProfileID
	})
	result.Queue.Omitted = max(0, len(items)-preparationDisplayLimit)
	result.Queue.Items = items[:min(len(items), preparationDisplayLimit)]
	if result.WorkerState == "ready" {
		available := max(0, min(tools.PreparationConcurrency, pool.Effective)-result.ActiveCount)
		result.AvailableCount = &available
	}
	return result, nil
}
