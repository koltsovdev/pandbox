package docker

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/containerd/errdefs"
	"github.com/koltsovdev/pandbox/internal/artifact"
	appRuntime "github.com/koltsovdev/pandbox/internal/runtime"
	"github.com/moby/moby/client"
)

type localImageTestEngine struct {
	failureEngine
	imageErr                  error
	inspectedID, architecture string
	imageLookups              []string
}

func (e *localImageTestEngine) ImageInspect(ctx context.Context, id string, options ...client.ImageInspectOption) (client.ImageInspectResult, error) {
	e.imageLookups = append(e.imageLookups, id)
	if e.imageErr != nil {
		return client.ImageInspectResult{}, e.imageErr
	}
	result, err := e.failureEngine.ImageInspect(ctx, id, options...)
	if e.inspectedID != "" {
		result.ID = e.inspectedID
	}
	if e.architecture != "" {
		result.Architecture = e.architecture
	}
	return result, err
}
func TestLocalArtifactConsumerRejectsSubstitutionBeforeCreate(t *testing.T) {
	for _, test := range []struct {
		name, reason string
		mutate       func(*artifact.LocalImage, *localImageTestEngine)
	}{
		{"missing", "local_image_missing", func(i *artifact.LocalImage, e *localImageTestEngine) { e.imageErr = errdefs.ErrNotFound }},
		{"other engine", "engine_mismatch", func(i *artifact.LocalImage, e *localImageTestEngine) { i.EngineID = "foreign-engine" }},
		{"mutable alias", "invalid_runtime_spec", func(i *artifact.LocalImage, e *localImageTestEngine) { i.ImageID = "pandbox-attempt:latest" }},
		{"substituted ID", "image_identity_mismatch", func(i *artifact.LocalImage, e *localImageTestEngine) {
			e.inspectedID = "sha256:" + strings.Repeat("f", 64)
		}},
		{"wrong native platform", "image_platform_mismatch", func(i *artifact.LocalImage, e *localImageTestEngine) { e.info.Architecture = "aarch64" }},
		{"wrong platform", "image_platform_mismatch", func(i *artifact.LocalImage, e *localImageTestEngine) { e.architecture = "arm64" }},
		{"permission denied", "permission_denied", func(i *artifact.LocalImage, e *localImageTestEngine) { e.imageErr = errdefs.ErrPermissionDenied }},
	} {
		t.Run(test.name, func(t *testing.T) {
			identity := testLocalImage("a")
			engine := &localImageTestEngine{}
			test.mutate(&identity, engine)
			runtime := &Runtime{engine: engine, installationID: "test-installation"}
			spec := workspaceSpec("frozen-local")
			spec.Image, spec.LocalImage = identity.ImageID, identity
			_, err := runtime.EnsureWorkspace(context.Background(), spec)
			if err == nil || appRuntime.ProvisioningReason(err) != test.reason || engine.createCalls != 0 {
				t.Fatalf("error=%v reason=%s creates=%d", err, appRuntime.ProvisioningReason(err), engine.createCalls)
			}
			for _, id := range engine.imageLookups {
				if id != identity.ImageID {
					t.Fatalf("resolved alias %q", id)
				}
			}
		})
	}
}
func TestLocalArtifactVerificationPreservesExactIdentity(t *testing.T) {
	engine := &localImageTestEngine{}
	runtime := &Runtime{engine: engine}
	identity := testLocalImage("a")
	if err := runtime.VerifyLocalImage(context.Background(), identity); err != nil {
		t.Fatal(err)
	}
	if len(engine.imageLookups) != 1 || engine.imageLookups[0] != identity.ImageID {
		t.Fatal(engine.imageLookups)
	}
	if !appRuntime.PermanentProvisioningError(&appRuntime.ProvisioningFault{Reason: "local_image_missing", Cause: errors.New("evicted")}) {
		t.Fatal("missing local image must terminate accepted provisioning")
	}
}
func TestUpstreamMaterializationRejectsLocalIDAndMutableTag(t *testing.T) {
	runtime := &Runtime{engine: &failureEngine{}}
	for _, id := range []string{testLocalImage("a").ImageID, "mongo:8"} {
		if _, err := runtime.EnsureImage(context.Background(), id, "linux/amd64"); !errdefs.IsInvalidArgument(err) {
			t.Fatalf("EnsureImage(%s) error=%v", id, err)
		}
	}
}
