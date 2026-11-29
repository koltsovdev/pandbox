//go:build integration

package mongodb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/tools"
	"go.mongodb.org/mongo-driver/v2/bson"
	"os"
	"strings"
	"testing"
	"time"
)

// Real Mongo preserves the finite execution budget across worker/store restart.
// The outage is injected at the existing builder boundary, never by stopping a
// shared Engine. Recovery verifies an actual locally materialized scratch image.
func TestLocalMaterializationFailureAfterGateUsesDurableWorkerBudget(t *testing.T) {
	if os.Getenv("PANDBOX_TOOL_WORKER_CRASH_TESTS") != "1" {
		t.Skip("isolated Docker family required")
	}
	store, parent, uri := catalogIntegrationStore(t)
	ctx, cancel := context.WithTimeout(parent, 100*time.Second)
	defer cancel()
	t.Setenv("BUILDX_CONFIG", t.TempDir())
	b := &localFaultBuilder{builder: tools.BuildxBuilder{OwnerScope: "local-budget-" + strings.Repeat("c", 16), ImageLabels: ciToolImageLabels()}, outage: true}
	resolution := environment.Resolution{Platform: tools.DefaultPlatform, BaseImage: "scratch", BuildContract: "local-budget-fixture", BuildInputDigest: strings.Repeat("a", 64)}
	resolution.WorkspaceBuildKey, resolution.EnvironmentFingerprint, _ = resolution.Identity()
	initial := tools.Artifact{Kind: tools.ArtifactWorkspaceEnvironment, Environment: &resolution, BuildKey: resolution.WorkspaceBuildKey, Platform: resolution.Platform, BaseImage: resolution.BaseImage, BuildInputDigest: resolution.BuildInputDigest, BuildInput: []byte("frozen"), Status: tools.ArtifactQueued}
	if _, _, err := store.EnsureArtifact(ctx, initial, 2); err != nil {
		t.Fatal(err)
	}
	newWorker := func(s *Store) *tools.Worker {
		w, err := tools.NewWorker(s, []tools.ReleaseProvider{toolWorkerProvider{}}, b, tools.WorkerConfig{Service: tools.ServiceConfig{BaseImage: "scratch", Platform: tools.DefaultPlatform}, BuildTimeout: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	for attempt := int64(1); attempt <= tools.ArtifactMaxAttempts; attempt++ {
		if err := newWorker(store).BuildOne(ctx); err == nil {
			t.Fatal("outage was hidden")
		}
		a, err := store.Artifact(ctx, initial.BuildKey)
		if err != nil || a.ExecutionAttempts != attempt {
			t.Fatalf("budget=%+v err=%v", a, err)
		}
		if attempt < tools.ArtifactMaxAttempts {
			_, err = store.database.Collection(ToolArtifactsCollection).UpdateOne(ctx, bson.M{"_id": initial.BuildKey}, bson.M{"$set": bson.M{"next_attempt_at": time.Unix(0, 0)}})
			if err != nil {
				t.Fatal(err)
			}
		}
		if attempt == 2 {
			reopened, err := Open(ctx, uri)
			if err != nil {
				t.Fatal(err)
			}
			store = reopened
			defer reopened.Close(context.Background())
		}
	}
	failed, _ := store.Artifact(ctx, initial.BuildKey)
	if failed.Status != tools.ArtifactFailed {
		t.Fatal("not finite")
	}
	b.outage = false
	for range 2 {
		if err := newWorker(store).BuildOne(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if b.executions != int(tools.ArtifactMaxAttempts) {
		t.Fatal("restart/reset automatically rebuilt terminal failure")
	}
	_, err := store.database.Collection(ToolArtifactsCollection).UpdateOne(ctx, bson.M{"_id": initial.BuildKey}, bson.M{"$set": bson.M{"cleanup_pending": false, "updated_at": time.Now().Add(-tools.ArtifactRetryCooldown - time.Second)}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.RetryArtifact(ctx, initial.BuildKey, failed.Generation, "explicit-local-retry", 2); err != nil {
		t.Fatal(err)
	}
	if err := newWorker(store).BuildOne(ctx); err != nil {
		t.Fatal(err)
	}
	ready, err := store.Artifact(ctx, initial.BuildKey)
	if err != nil || ready.LocalImage.Validate() != nil || ready.ExecutionAttempts != 1 {
		t.Fatalf("ready=%+v %v", ready, err)
	}
	t.Log("local-after-gate-finite-worker: PASS; durable finite budget; restoration does not reset; explicit Retry preserves frozen input")
}

type localFaultBuilder struct {
	builder    tools.BuildxBuilder
	outage     bool
	executions int
}

func (b *localFaultBuilder) Preflight(ctx context.Context) error { return b.builder.Preflight(ctx) }
func (b *localFaultBuilder) Build(ctx context.Context, a tools.Artifact) (string, string, error) {
	b.executions++
	if b.outage {
		return "", "", &tools.ClassifiedError{Class: tools.FailureInfrastructure, Code: "engine_unavailable", Stage: "materializing", Message: "Injected unavailable Engine operation", Err: errors.New("fixture outage")}
	}
	local, err := b.builder.LocalCanary(ctx)
	if err != nil {
		return "", "", err
	}
	p := tools.ArtifactEvidence{SchemaVersion: tools.CapabilityEvidenceVersion, Kind: a.Kind, LocalImage: local, Image: local.ImageID, BuildKey: a.BuildKey, Platform: a.Platform, BaseImage: a.BaseImage, BuildInputDigest: a.BuildInputDigest, BuildContract: a.Environment.BuildContract, EnvironmentFingerprint: a.Environment.EnvironmentFingerprint}
	// This test injects the builder boundary to exercise durable Mongo retry,
	// not user commands in the scratch canary. Match the mandatory evidence
	// contract; the environment Docker family runs the actual verifier.
	profile := `{"uid":1000,"path":"/usr/bin:/bin","environment":{}}`
	p.Workspace = &tools.WorkspaceVerification{Image: local.ImageID, Platform: a.Platform, ProfileJSON: profile, ProfileDigest: fmt.Sprintf("%x", sha256.Sum256([]byte(profile))), Checks: []tools.WorkspaceCheck{{ID: "process-profile", Component: "Process profile", Status: tools.CapabilityVerified}}}
	data, _ := json.Marshal(p)
	return local.ImageID, string(data), nil
}
func (b *localFaultBuilder) CleanupArtifactResources(context.Context, tools.Artifact) error {
	return nil
}
