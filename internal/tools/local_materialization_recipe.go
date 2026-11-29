package tools

import (
	"context"
	"github.com/koltsovdev/pandbox/internal/artifact"
)

// LocalMaterializationRecipe binds the accepted artifact and the recipe's
// explicit local inputs to one exporter/import operation.
type LocalMaterializationRecipe struct {
	Artifact         Artifact
	Directory        string
	Arguments        []string
	Inputs           []string
	InputIDs         map[string]string
	observeOCIInputs func([]string)
}

// MaterializeLocalImage shares the worker's exporter/identity boundary with
// explicit mutation recipes without duplicating the input/export/import protocol.
func (b BuildxBuilder) MaterializeLocalImage(ctx context.Context, recipe LocalMaterializationRecipe) (artifact.LocalImage, error) {
	return b.materializeLocal(ctx, recipe)
}
