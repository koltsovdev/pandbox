package mongodb

import (
	"context"
	"strings"
	"time"

	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/tools"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func preparationSelectors(p environment.Profile) map[string]environment.Selector {
	selectors := map[string]environment.Selector{}
	definition := p.TargetDefinition()
	for _, tool := range definition.Tools {
		selectors["tools:"+tool.ID] = tool.Selector
	}
	for _, service := range definition.Services {
		selectors["services:"+service.ID] = service.Selector
	}
	if browser := definition.Browser; browser != nil {
		selectors["browser:"+browser.ID] = browser.Selector
	}
	return selectors
}

func preparationCatalogKey(config tools.ServiceConfig, selector string) tools.ComponentCatalogKey {
	kind, id, _ := strings.Cut(selector, ":")
	return config.ComponentKey(kind, id)
}

func (s *Store) preparationInputCatalogs(ctx context.Context, profiles []environment.Profile, config tools.ServiceConfig) (map[string]tools.ComponentCatalog, error) {
	ids := map[string]bool{}
	for _, profile := range profiles {
		if profile.Desired != nil {
			continue
		}
		for selector := range preparationSelectors(profile) {
			ids[preparationCatalogKey(config, selector).StorageID()] = true
		}
	}
	return s.preparationCatalogs(ctx, ids)
}

func (s *Store) preparationCatalogs(ctx context.Context, ids map[string]bool) (map[string]tools.ComponentCatalog, error) {
	keys := bson.A{}
	for key := range ids {
		keys = append(keys, key)
	}
	cursor, err := s.database.Collection(ToolCatalogsCollection).Find(ctx, bson.M{"_id": bson.M{"$in": keys}})
	if err != nil {
		return nil, err
	}
	var records []tools.ComponentCatalog
	if err := cursor.All(ctx, &records); err != nil {
		return nil, err
	}
	result := map[string]tools.ComponentCatalog{}
	for _, record := range records {
		result[record.ID] = record
	}
	return result, nil
}

func profilePreparationInputsReady(p environment.Profile, catalogs map[string]tools.ComponentCatalog, config tools.ServiceConfig, now time.Time) bool {
	if p.Status == "failed" && !p.RetryRequested {
		return false
	}
	for selector, choice := range preparationSelectors(p) {
		key := preparationCatalogKey(config, selector).StorageID()
		if _, _, err := tools.ResolveComponentSelector(catalogs[key], choice, now); err != nil {
			return false
		}
	}
	return true
}
