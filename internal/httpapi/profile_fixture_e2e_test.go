//go:build e2e

package httpapi

import (
	"context"
	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/moby/moby/client"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/store/mongodb"
	"github.com/koltsovdev/pandbox/internal/tools"
)

// seedReadyDefaultE2E publishes a prebuilt, immutable workspace fixture through
// the same profile CAS boundary as the worker. The cold environment family
// exercises the worker and artifact queue separately.
func seedReadyDefaultE2E(t *testing.T, ctx context.Context, store *mongodb.Store, baseImage, workspaceImage string) environment.Profile {
	t.Helper()
	if workspaceImage == "" {
		t.Fatal("PANDBOX_TEST_WORKSPACE_IMAGE is required for the API E2E")
	}
	profile, err := store.EnvironmentProfile(ctx, "owner", environment.DefaultProfileID)
	if err != nil {
		t.Fatal(err)
	}
	if profile.ReadyForCreate(time.Now()) {
		return profile
	}
	resolution := readyWorkspaceResolutionE2E(t, ctx, baseImage, workspaceImage)
	now := resolution.ResolvedAt
	if applied, err := store.SetEnvironmentDesiredCAS(ctx, profile.ID, profile.Revision, resolution, now); err != nil || !applied {
		t.Fatalf("set E2E Default desired: applied=%t err=%v", applied, err)
	}
	if applied, err := store.CompleteEnvironmentResolutionCAS(ctx, profile.ID, profile.Revision, resolution.EnvironmentFingerprint, resolution, now); err != nil || !applied {
		t.Fatalf("publish E2E Default ready: applied=%t err=%v", applied, err)
	}
	profile, err = store.EnvironmentProfile(ctx, "owner", profile.ID)
	if err != nil || !profile.ReadyForCreate(now) {
		t.Fatalf("E2E Default readiness: profile=%+v err=%v", profile, err)
	}
	return profile
}

// Both provider and API journeys consume the same inspected immutable fixture.
func readyWorkspaceResolutionE2E(t *testing.T, ctx context.Context, baseImage, workspaceImage string) environment.Resolution {
	t.Helper()
	localImage := e2eLocalImage(t, ctx, workspaceImage)
	now := time.Now().UTC()
	resolution := environment.Resolution{
		ResolvedAt: now, ValidUntil: now.Add(2 * time.Hour), Platform: localImage.Platform,
		BaseImage: baseImage, BuildContract: "e2e-workspace-fixture-v1", InstallerIdentity: "prebuilt-fixture", BuildInputDigest: "e2e-fixture",
		Tools: []environment.Tool{
			{ID: "codex", Version: "0.157.0", Backend: "npm", SourceIdentity: "npm:@openai/codex@0.157.0", CatalogRev: 1},
			{ID: "claude", Version: "2.1.311", Backend: "npm", SourceIdentity: "npm:@anthropic-ai/claude-code@2.1.311", CatalogRev: 1},
			{ID: "gitlab-cli", Version: "1.116.0", Backend: "aqua", SourceIdentity: "gitlab-cli:v1.116.0", CatalogRev: 1},
		},
		WorkspaceImage: localImage.ImageID, LocalImage: localImage, Services: []environment.Service{},
		CodexCapabilityEvidence: "e2e-prebuilt-codex", CodexAdapterContract: tools.CodexObserverContractV1,
		CodexMetadataProvider: tools.CodexObserverProviderV1,
	}
	var err error
	resolution.WorkspaceBuildKey, resolution.EnvironmentFingerprint, err = resolution.Identity()
	if err != nil {
		t.Fatal(err)
	}
	return resolution
}

func e2eLocalImage(t *testing.T, ctx context.Context, reference string) artifact.LocalImage {
	t.Helper()
	engine, err := client.New(client.FromEnv)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	info, err := engine.Info(ctx, client.InfoOptions{})
	if err != nil {
		t.Fatal(err)
	}
	inspected, err := engine.ImageInspect(ctx, reference)
	if err != nil {
		t.Fatal(err)
	}
	identity := artifact.LocalImage{EngineID: info.Info.ID, ImageID: inspected.ID, Platform: inspected.Os + "/" + inspected.Architecture}
	if err := identity.Validate(); err != nil {
		t.Fatal(err)
	}
	return identity
}

type e2eLocalToolCatalog struct{ Base, Bundle artifact.LocalImage }

func (c e2eLocalToolCatalog) ReadyForRole(context.Context, string, string) (artifact.LocalImage, artifact.Ref, error) {
	return c.Base, artifact.Ref{LocalImage: c.Bundle}, nil
}
func (e2eLocalToolCatalog) ConfirmArtifactUse(context.Context, artifact.Ref) (bool, error) {
	return true, nil
}
