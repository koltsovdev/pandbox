package mongodb

import (
	"context"
	"errors"
	"time"

	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/tools"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// List, individual responses and CLI diagnostics share these three bounded
// reads. Missing documents and a failed storage read are different outcomes.
func (s *Store) ProjectEnvironmentProfiles(ctx context.Context, profiles []environment.Profile, config tools.ServiceConfig, now time.Time) ([]environment.Profile, error) {
	keys := map[string]bool{}
	catalogIDs := map[string]bool{}
	for _, profile := range profiles {
		if profile.Ready != nil {
			keys[profile.Ready.WorkspaceBuildKey] = true
		}
		if profile.Desired != nil {
			keys[profile.Desired.WorkspaceBuildKey] = true
		}
		for selector := range preparationSelectors(profile) {
			catalogIDs[preparationCatalogKey(config, selector).StorageID()] = true
		}
	}
	artifactKeys := []string{}
	for key := range keys {
		artifactKeys = append(artifactKeys, key)
	}
	cursor, err := s.database.Collection(ToolArtifactsCollection).Find(ctx, bson.M{"_id": bson.M{"$in": artifactKeys}})
	if err != nil {
		return nil, err
	}
	var artifacts []tools.Artifact
	if err := cursor.All(ctx, &artifacts); err != nil {
		return nil, err
	}
	byArtifact := map[string]tools.Artifact{}
	for _, a := range artifacts {
		byArtifact[a.BuildKey] = a
	}
	byCatalog, err := s.preparationCatalogs(ctx, catalogIDs)
	if err != nil {
		return nil, err
	}
	var worker tools.WorkerState
	if err := s.database.Collection(ToolWorkerStateCollection).FindOne(ctx, bson.M{"_id": tools.WorkerStateID}).Decode(&worker); err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return nil, err
	}
	result := make([]environment.Profile, 0, len(profiles))
	for _, profile := range profiles {
		var artifact *tools.Artifact
		if profile.Desired != nil {
			if a, ok := byArtifact[profile.Desired.WorkspaceBuildKey]; ok {
				artifact = &a
			}
		}
		relevant := map[string]tools.ComponentCatalog{}
		for selector := range preparationSelectors(profile) {
			key := preparationCatalogKey(config, selector)
			c, ok := byCatalog[key.StorageID()]
			if !ok {
				c = tools.ComponentCatalog{Key: key, Refresh: tools.CatalogRefresh{Phase: tools.CatalogIdle}}
			}
			relevant[selector] = c
		}
		if profile.Ready != nil {
			a, exists := byArtifact[profile.Ready.WorkspaceBuildKey]
			if !readyReleaseUsable(profile, a, exists, now) {
				profile.Ready = nil
			}
		}
		result = append(result, tools.ProjectProfilePreparation(profile, artifact, relevant, worker, now))
	}
	return result, nil
}
