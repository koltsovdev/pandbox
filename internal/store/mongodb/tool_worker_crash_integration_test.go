//go:build integration

package mongodb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/tools"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const toolWorkerCrashChild = "PANDBOX_TOOL_WORKER_CRASH_CHILD"

// TestToolWorkerCrashBoundaryRecovery proves that a replacement worker can
// resume the two durable boundaries around the externally visible image build:
// frozen input and verified build output awaiting publication.
func TestToolWorkerCrashBoundaryRecovery(t *testing.T) {
	if boundary := os.Getenv(toolWorkerCrashChild); boundary != "" {
		runToolWorkerCrashChild(t, boundary)
		return
	}
	if os.Getenv("PANDBOX_TOOL_WORKER_CRASH_TESTS") != "1" {
		t.Skip("extended tool-worker crash tests are disabled")
	}
	baseURI := os.Getenv("MONGO_TEST_URI")
	if baseURI == "" {
		t.Fatal("MONGO_TEST_URI is required")
	}
	for _, boundary := range []string{"build_input_frozen", "image_built_before_publication"} {
		t.Run(boundary, func(t *testing.T) {
			uri, databaseName := isolatedIntegrationURI(t, baseURI)
			t.Cleanup(func() { dropIntegrationDatabase(t, uri, databaseName) })
			artifact := toolWorkerCrashArtifact(boundary)
			if boundary == "image_built_before_publication" && os.Getenv("PANDBOX_REAL_TOOL_WORKER_CRASH_TESTS") == "1" {
				artifact = realToolWorkerCrashArtifact(t, boundary)
				configureCrashBuilderState(t)
				t.Setenv("PANDBOX_TOOL_WORKER_CRASH_OWNER", databaseName)
			}
			seedToolWorkerArtifact(t, uri, artifact)

			marker := t.TempDir() + "/reached"
			command := exec.Command(os.Args[0], "-test.run=^TestToolWorkerCrashBoundaryRecovery$", "-test.v")
			command.Env = append(os.Environ(),
				toolWorkerCrashChild+"="+boundary,
				"PANDBOX_TOOL_WORKER_CRASH_URI="+uri,
				"PANDBOX_TOOL_WORKER_CRASH_MARKER="+marker,
			)
			command.Stdout, command.Stderr = os.Stdout, os.Stderr
			if err := command.Start(); err != nil {
				t.Fatal(err)
			}
			childDone := make(chan error, 1)
			go func() { childDone <- command.Wait() }()
			t.Cleanup(func() {
				_ = command.Process.Kill()
			})
			waitForToolWorkerMarker(t, marker, toolWorkerCrashBuildTimeout()+5*time.Second, childDone)
			if err := command.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			<-childDone

			store := openToolWorkerStore(t, uri)
			before, err := store.Artifact(context.Background(), artifact.BuildKey)
			if err != nil {
				t.Fatal(err)
			}
			if before.Status != tools.ArtifactBuilding || (artifact.Tool == "codex" && before.BuildInputDigest == "") {
				t.Fatalf("crash boundary was not durable: %+v", before)
			}
			if _, err := store.database.Collection(ToolArtifactsCollection).UpdateOne(context.Background(), bson.M{"_id": artifact.BuildKey}, bson.M{"$set": bson.M{"lease_expires_at": time.Unix(0, 0).UTC()}}); err != nil {
				t.Fatal(err)
			}
			worker := newToolWorkerForCrashTest(t, store, toolWorkerCrashBuilderForEnvironment())
			if err := worker.BuildOne(context.Background()); err != nil {
				t.Fatal(err)
			}
			after, err := store.Artifact(context.Background(), artifact.BuildKey)
			if err != nil {
				t.Fatal(err)
			}
			if after.Status != tools.ArtifactReady || after.BuildInputDigest != before.BuildInputDigest || after.Image == "" {
				t.Fatalf("replacement worker did not preserve and publish the artifact: before=%+v after=%+v", before, after)
			}
			if after.BuildKey != before.BuildKey || after.SourceIdentity != before.SourceIdentity || after.SourceURL != before.SourceURL || after.Integrity != before.Integrity || after.BaseImage != before.BaseImage || after.Platform != before.Platform || after.RecipeRevision != before.RecipeRevision {
				t.Fatalf("replacement worker changed frozen build inputs: before=%+v after=%+v", before, after)
			}
			if boundary == "image_built_before_publication" && os.Getenv("PANDBOX_REAL_TOOL_WORKER_CRASH_TESTS") == "1" && after.LocalImage.Validate() != nil {
				t.Fatalf("real recovered build was not published by immutable digest: %q", after.Image)
			}
			_ = store.Close(context.Background())
		})
	}
}

// TestFailedArtifactCleanupSurvivesRetryExhaustion keeps external-resource
// recovery independent from the finite build retry budget. The Docker command
// is a controllable adapter boundary; MongoDB and Worker are production code.
func TestFailedArtifactCleanupSurvivesRetryExhaustion(t *testing.T) {
	if os.Getenv("PANDBOX_TOOL_WORKER_CRASH_TESTS") != "1" {
		t.Skip("extended tool-worker crash tests are disabled")
	}
	baseURI := os.Getenv("MONGO_TEST_URI")
	if baseURI == "" {
		t.Fatal("MONGO_TEST_URI is required")
	}
	uri, databaseName := isolatedIntegrationURI(t, baseURI)
	t.Cleanup(func() { dropIntegrationDatabase(t, uri, databaseName) })
	store := openToolWorkerStore(t, uri)
	defer store.Close(context.Background())

	directory := t.TempDir()
	binary := filepath.Join(directory, "docker")
	resource := filepath.Join(directory, "resource.json")
	unavailable := filepath.Join(directory, "remove-unavailable")
	script := `#!/bin/sh
set -eu
case "$1 $2" in
  "ps -aq") test ! -f "$PANDBOX_TEST_RESOURCE" || printf '%064d\n' 0 ;;
  "container inspect") test -f "$PANDBOX_TEST_RESOURCE" && cat "$PANDBOX_TEST_RESOURCE" ;;
  "rm -f")
    if [ -f "$PANDBOX_TEST_REMOVE_UNAVAILABLE" ]; then printf 'temporary Docker removal failure\n' >&2; exit 1; fi
    rm -f "$PANDBOX_TEST_RESOURCE" ;;
esac
`
	if err := os.WriteFile(binary, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(unavailable, []byte("outage"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PANDBOX_TEST_RESOURCE", resource)
	t.Setenv("PANDBOX_TEST_REMOVE_UNAVAILABLE", unavailable)

	release := tools.Release{Tool: "gitlab-cli", Version: "1.116.0", SourceIdentity: "release", SourceURL: "https://example.invalid/glab.tar.gz", Integrity: strings.Repeat("a", 64)}
	config := tools.ServiceConfig{BaseImage: "sha256:" + strings.Repeat("c", 64), Platform: "linux/amd64", RecipeRevision: tools.CurrentRecipeRevision}
	artifact := tools.Artifact{BuildKey: tools.BuildKey(release, config), Tool: release.Tool, Version: release.Version, SourceIdentity: release.SourceIdentity, SourceURL: release.SourceURL, Integrity: release.Integrity, Platform: config.Platform, BaseImage: config.BaseImage, RecipeRevision: config.RecipeRevision, Priority: 100, Status: tools.ArtifactQueued}
	if _, created, err := store.EnsureArtifact(context.Background(), artifact, 1); err != nil || !created {
		t.Fatalf("seed artifact: created=%t err=%v", created, err)
	}
	builder := &exhaustedCleanupBuildFixture{cleaner: tools.BuildxBuilder{DockerBinary: binary, OwnerScope: "installation"}, resource: resource}
	worker := newToolWorkerForCrashTest(t, store, builder)
	for generation := int64(1); generation <= 3; generation++ {
		if err := worker.BuildOne(context.Background()); err == nil {
			t.Fatal("expected injected recipe failure")
		}
		after, err := store.Artifact(context.Background(), artifact.BuildKey)
		if err != nil || after.Generation != generation {
			t.Fatalf("generation=%d want=%d err=%v", after.Generation, generation, err)
		}
		if _, err := store.database.Collection(ToolArtifactsCollection).UpdateOne(context.Background(), bson.M{"_id": artifact.BuildKey}, bson.M{"$set": bson.M{"next_attempt_at": time.Unix(0, 0).UTC()}}); err != nil {
			t.Fatal(err)
		}
	}
	failed, err := store.Artifact(context.Background(), artifact.BuildKey)
	if err != nil || failed.Status != tools.ArtifactFailed || !failed.CleanupPending || failed.ExecutionAttempts != tools.ArtifactMaxAttempts || builder.buildCalls != 3 {
		t.Fatalf("exhausted artifact=%+v err=%v", failed, err)
	}
	// Cleanup remains executable after build admission is exhausted. Exercise
	// its actual Docker error and persisted backoff before restoring the adapter.
	if err := worker.BuildOne(context.Background()); err == nil {
		t.Fatal("expected injected Docker cleanup failure after retry exhaustion")
	}
	deferred, err := store.Artifact(context.Background(), artifact.BuildKey)
	if err != nil || deferred.CleanupAttempts != 1 || !deferred.CleanupPending || builder.buildCalls != 3 {
		t.Fatalf("cleanup was not durably deferred independently of builds: %+v err=%v", deferred, err)
	}
	if _, err := store.database.Collection(ToolArtifactsCollection).UpdateOne(context.Background(), bson.M{"_id": artifact.BuildKey}, bson.M{"$set": bson.M{"cleanup_next_attempt_at": time.Unix(0, 0)}}); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(unavailable); err != nil {
		t.Fatal(err)
	}
	replacement := newToolWorkerForCrashTest(t, store, builder)
	if err := replacement.BuildOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(resource); !os.IsNotExist(err) {
		t.Fatalf("replacement worker left failed-build smoke resource: %v", err)
	}
	cleaned, err := store.Artifact(context.Background(), artifact.BuildKey)
	if err != nil || cleaned.Status != tools.ArtifactFailed || cleaned.CleanupPending {
		t.Fatalf("cleanup changed permanent result or remained pending: artifact=%+v err=%v", cleaned, err)
	}
}

// Only build dispatch is injected here. The worker, Mongo budget/fences and
// BuildxBuilder's smoke ownership checks and cleanup are production code.
type exhaustedCleanupBuildFixture struct {
	cleaner    tools.BuildxBuilder
	resource   string
	buildCalls int
}

func (b *exhaustedCleanupBuildFixture) Build(_ context.Context, a tools.Artifact) (string, string, error) {
	b.buildCalls++
	attempt := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%d", a.BuildKey, a.Claimant, a.Generation)))
	labels := map[string]string{
		"io.pandbox.tool-smoke": "true", "io.pandbox.tool-owner": "installation",
		"io.pandbox.tool-build-key": a.BuildKey, "io.pandbox.tool-attempt": fmt.Sprintf("%x", attempt),
		"io.pandbox.tool-claimant": a.Claimant, "io.pandbox.tool-generation": fmt.Sprint(a.Generation),
	}
	data, err := json.Marshal(labels)
	if err == nil {
		err = os.WriteFile(b.resource, data, 0600)
	}
	if err != nil {
		return "", "", err
	}
	return "", "", errors.New("injected immutable recipe failure")
}
func (b *exhaustedCleanupBuildFixture) CleanupArtifactResources(ctx context.Context, a tools.Artifact) error {
	return b.cleaner.CleanupArtifactResources(ctx, a)
}

func TestArtifactCleanupBackoffDoesNotStarveOtherArtifacts(t *testing.T) {
	if os.Getenv("PANDBOX_TOOL_WORKER_CRASH_TESTS") != "1" {
		t.Skip("extended tool-worker crash tests are disabled")
	}
	baseURI := os.Getenv("MONGO_TEST_URI")
	if baseURI == "" {
		t.Fatal("MONGO_TEST_URI is required")
	}
	uri, databaseName := isolatedIntegrationURI(t, baseURI)
	t.Cleanup(func() { dropIntegrationDatabase(t, uri, databaseName) })
	store := openToolWorkerStore(t, uri)
	defer store.Close(context.Background())
	ctx := context.Background()

	keys := []string{strings.Repeat("a", 64), strings.Repeat("b", 64)}
	for _, key := range keys {
		artifact := toolWorkerCrashArtifact("cleanup-fairness-" + key[:1])
		artifact.BuildKey = key
		if _, created, err := store.EnsureArtifact(ctx, artifact, 1); err != nil || !created {
			t.Fatalf("seed artifact %s: created=%t err=%v", key[:1], created, err)
		}
		for generation := int64(1); generation <= 3; generation++ {
			claimed, ok, err := store.ClaimArtifact(ctx, "cleanup-worker", time.Minute)
			if err != nil || !ok || claimed.BuildKey != key {
				t.Fatalf("claim artifact %s generation %d: claimed=%+v ok=%t err=%v", key[:1], generation, claimed, ok, err)
			}
			if applied, err := store.FailArtifact(ctx, key, claimed.Claimant, claimed.Generation, "immutable build failure "+key[:1]); err != nil || !applied {
				t.Fatalf("fail artifact %s generation %d: applied=%t err=%v", key[:1], generation, applied, err)
			}
			if generation < 3 {
				if _, err := store.database.Collection(ToolArtifactsCollection).UpdateOne(ctx, bson.M{"_id": key}, bson.M{"$set": bson.M{"next_attempt_at": time.Unix(0, 0).UTC()}}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}

	cleaner := &selectiveArtifactCleaner{blockedKey: keys[0], blocked: true, calls: map[string]int{}}
	firstWorker := newToolWorkerForCrashTest(t, store, cleaner)
	if err := firstWorker.BuildOne(ctx); err == nil {
		t.Fatal("blocked artifact cleanup unexpectedly succeeded")
	}
	deferred, err := store.Artifact(ctx, keys[0])
	if err != nil || deferred.Status != tools.ArtifactFailed || deferred.Generation != 3 || deferred.CleanupAttempts != 1 || deferred.CleanupNextAttemptAt == nil || deferred.Failure != "immutable build failure a" {
		t.Fatalf("deferred artifact A=%+v err=%v", deferred, err)
	}

	replacement := newToolWorkerForCrashTest(t, store, cleaner)
	if err := replacement.BuildOne(ctx); err != nil {
		t.Fatal(err)
	}
	cleanedB, err := store.Artifact(ctx, keys[1])
	if err != nil || cleanedB.Status != tools.ArtifactFailed || cleanedB.Generation != 3 || cleanedB.CleanupPending || cleanedB.Failure != "immutable build failure b" || cleaner.calls[keys[1]] != 1 {
		t.Fatalf("healthy artifact B was starved: artifact=%+v calls=%d err=%v", cleanedB, cleaner.calls[keys[1]], err)
	}
	if cleaner.calls[keys[0]] != 1 {
		t.Fatalf("persisted backoff was ignored after worker replacement: A calls=%d", cleaner.calls[keys[0]])
	}

	if _, err := store.database.Collection(ToolArtifactsCollection).UpdateOne(ctx, bson.M{"_id": keys[0]}, bson.M{"$set": bson.M{"cleanup_next_attempt_at": time.Unix(0, 0).UTC()}}); err != nil {
		t.Fatal(err)
	}
	cleaner.blocked = false
	if err := replacement.BuildOne(ctx); err != nil {
		t.Fatal(err)
	}
	cleanedA, err := store.Artifact(ctx, keys[0])
	if err != nil || cleanedA.Status != tools.ArtifactFailed || cleanedA.Generation != 3 || cleanedA.CleanupPending || cleanedA.Failure != "immutable build failure a" || cleaner.calls[keys[0]] != 2 || cleaner.buildCalls != 0 {
		t.Fatalf("artifact A recovery changed build result: artifact=%+v cleanup_calls=%d build_calls=%d err=%v", cleanedA, cleaner.calls[keys[0]], cleaner.buildCalls, err)
	}
	if applied, err := store.DeferArtifactCleanup(ctx, keys[0], 3, 1, time.Second, "late cleanup error"); err != nil || applied {
		t.Fatalf("late cleanup failure resurrected completed intent: applied=%t err=%v", applied, err)
	}
}

type selectiveArtifactCleaner struct {
	blockedKey string
	blocked    bool
	calls      map[string]int
	buildCalls int
}

func (b *selectiveArtifactCleaner) Build(context.Context, tools.Artifact) (string, string, error) {
	b.buildCalls++
	return "", "", errors.New("build must not run during failed-artifact cleanup")
}

func (b *selectiveArtifactCleaner) CleanupArtifactResources(_ context.Context, artifact tools.Artifact) error {
	b.calls[artifact.BuildKey]++
	if artifact.BuildKey == b.blockedKey && b.blocked {
		return errors.New("container-specific cleanup failure")
	}
	return nil
}

type toolWorkerCrashRepository struct {
	*Store
	boundary string
	marker   string
}

func (r *toolWorkerCrashRepository) FreezeArtifactBuildInput(ctx context.Context, key, claimant string, generation int64, input []byte, digest string) (tools.Artifact, bool, error) {
	artifact, frozen, err := r.Store.FreezeArtifactBuildInput(ctx, key, claimant, generation, input, digest)
	if err == nil && frozen && r.boundary == "build_input_frozen" {
		r.stop()
	}
	return artifact, frozen, err
}

func (r *toolWorkerCrashRepository) CompleteArtifact(ctx context.Context, key, claimant string, generation int64, image, evidence string) (bool, error) {
	if r.boundary == "image_built_before_publication" {
		r.stop()
	}
	return r.Store.CompleteArtifact(ctx, key, claimant, generation, image, evidence)
}

func (r *toolWorkerCrashRepository) stop() {
	if err := os.WriteFile(r.marker, []byte(r.boundary), 0o600); err != nil {
		panic(err)
	}
	select {}
}

type toolWorkerCrashBuilder struct{}

func (toolWorkerCrashBuilder) PrepareBuildInput(context.Context, tools.Artifact) ([]byte, error) {
	return []byte(`{"package":"frozen"}`), nil
}

func (toolWorkerCrashBuilder) Build(_ context.Context, artifact tools.Artifact) (string, string, error) {
	image := "sha256:" + strings.Repeat("d", 64)
	verified := tools.CapabilityResult{Status: tools.CapabilityVerified}
	proof := tools.ArtifactEvidence{
		SchemaVersion: tools.CapabilityEvidenceVersion,
		LocalImage:    localTestImage(image), Image: image,
		BuildKey: artifact.BuildKey, Platform: artifact.Platform,
		BaseImage: artifact.BaseImage, RecipeRevision: artifact.RecipeRevision,
		SourceIdentity: artifact.SourceIdentity, SourceIntegrity: artifact.Integrity,
		BuildInputDigest: artifact.BuildInputDigest, Tool: artifact.Tool, Version: artifact.Version,
		ProbeProfile: tools.CodexProbeProfileV3,
		Codex: &tools.CodexCapabilityReport{
			ManagedExec: verified, PlainTUI: verified, AppServer: verified, AuthOwner: verified,
			Observer: tools.CapabilityResult{Status: tools.CapabilityVerified, AdapterContract: tools.CodexObserverContractV1, MetadataProvider: tools.CodexObserverProviderV1},
		},
	}
	evidence, _ := json.Marshal(proof)
	return image, string(evidence), nil
}

type toolWorkerProvider struct{}

func (toolWorkerProvider) Tool() string { return "codex" }
func (toolWorkerProvider) Discover(context.Context) ([]tools.Release, string, error) {
	return nil, "", nil
}

func runToolWorkerCrashChild(t *testing.T, boundary string) {
	store := openToolWorkerStore(t, os.Getenv("PANDBOX_TOOL_WORKER_CRASH_URI"))
	defer store.Close(context.Background())
	repository := &toolWorkerCrashRepository{Store: store, boundary: boundary, marker: os.Getenv("PANDBOX_TOOL_WORKER_CRASH_MARKER")}
	worker := newToolWorkerForCrashTest(t, repository, toolWorkerCrashBuilderForEnvironment())
	if err := worker.BuildOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Fatal("crash worker passed its barrier")
}

func newToolWorkerForCrashTest(t *testing.T, repository tools.WorkerRepository, builder tools.ArtifactBuilder) *tools.Worker {
	t.Helper()
	buildTimeout := toolWorkerCrashBuildTimeout()
	worker, err := tools.NewWorker(repository, []tools.ReleaseProvider{toolWorkerProvider{}}, builder, tools.WorkerConfig{BuildTimeout: buildTimeout, Lease: buildTimeout + time.Minute, Service: tools.ServiceConfig{BaseImage: "sha256:" + strings.Repeat("b", 64), Platform: "linux/amd64", RecipeRevision: tools.CurrentRecipeRevision}})
	if err != nil {
		t.Fatal(err)
	}
	return worker
}

func toolWorkerCrashBuildTimeout() time.Duration {
	if os.Getenv("PANDBOX_REAL_TOOL_WORKER_CRASH_TESTS") == "1" && os.Getenv("PANDBOX_TOOL_WORKER_CRASH_OWNER") != "" {
		return 10 * time.Minute
	}
	return 10 * time.Second
}

func toolWorkerCrashBuilderForEnvironment() tools.ArtifactBuilder {
	if owner := os.Getenv("PANDBOX_TOOL_WORKER_CRASH_OWNER"); owner != "" {
		return tools.BuildxBuilder{OwnerScope: owner, ImageLabels: ciToolImageLabels()}
	}
	return toolWorkerCrashBuilder{}
}

func realToolWorkerCrashArtifact(t *testing.T, suffix string) tools.Artifact {
	t.Helper()
	base := os.Getenv("PANDBOX_TEST_SANDBOX_IMAGE")
	if base == "" {
		t.Fatal("sandbox image is required for real tool-worker crash recovery")
	}
	resolved, err := tools.ResolveLocalImage(context.Background(), "docker", base)
	if err != nil {
		t.Fatal(err)
	}
	checksum := "173cc61ea94c562f2ccd831f320d25b73982192e82810064552282482e3713ea"
	if runtime.GOARCH == "arm64" {
		checksum = "3e59a0c5db5b281c552543cc1018873ecdd551b07737cfdb932c6543aa39d88c"
	}
	release := tools.Release{
		Tool: "gitlab-cli", Version: "1.116.0",
		SourceIdentity: "gitlab-cli:v1.116.0:" + suffix,
		SourceURL:      "https://gitlab.com/gitlab-org/cli/-/releases/v1.116.0/downloads/glab_1.116.0_linux_" + runtime.GOARCH + ".tar.gz",
		Integrity:      checksum,
	}
	config := tools.ServiceConfig{BaseImage: resolved, Platform: "linux/" + runtime.GOARCH, RecipeRevision: tools.CurrentRecipeRevision}
	return tools.Artifact{BuildKey: tools.BuildKey(release, config), Tool: release.Tool, Version: release.Version, SourceIdentity: release.SourceIdentity, SourceURL: release.SourceURL, Integrity: release.Integrity, Platform: config.Platform, BaseImage: config.BaseImage, RecipeRevision: config.RecipeRevision, Priority: 100, Status: tools.ArtifactQueued}
}

func ciToolImageLabels() map[string]string {
	labels := map[string]string{}
	if raw := os.Getenv("PANDBOX_RESOURCE_LABELS"); raw != "" {
		if err := json.Unmarshal([]byte(raw), &labels); err != nil {
			panic(fmt.Sprintf("decode PANDBOX_RESOURCE_LABELS: %v", err))
		}
	}
	return labels
}

func toolWorkerCrashArtifact(suffix string) tools.Artifact {
	release := tools.Release{Tool: "codex", Version: "0.153.1", SourceIdentity: "npm:codex-0.153.1:" + suffix, SourceURL: "https://example.invalid/codex.tgz", Integrity: "sha512-source"}
	config := tools.ServiceConfig{BaseImage: "sha256:" + strings.Repeat("b", 64), Platform: "linux/amd64", RecipeRevision: tools.CurrentRecipeRevision}
	return tools.Artifact{BuildKey: tools.BuildKey(release, config), Tool: release.Tool, Version: release.Version, SourceIdentity: release.SourceIdentity, SourceURL: release.SourceURL, Integrity: release.Integrity, Platform: config.Platform, BaseImage: config.BaseImage, RecipeRevision: config.RecipeRevision, Priority: 100, Status: tools.ArtifactQueued}
}

func seedToolWorkerArtifact(t *testing.T, uri string, artifact tools.Artifact) {
	t.Helper()
	store := openToolWorkerStore(t, uri)
	defer store.Close(context.Background())
	if _, created, err := store.EnsureArtifact(context.Background(), artifact, 1); err != nil || !created {
		t.Fatalf("seed artifact: created=%t err=%v", created, err)
	}
}

func openToolWorkerStore(t *testing.T, uri string) *Store {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	store, err := Open(ctx, uri)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func waitForToolWorkerMarker(t *testing.T, marker string, timeout time.Duration, childDone <-chan error) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := os.Stat(marker); err == nil {
			return
		}
		select {
		case err := <-childDone:
			t.Fatalf("tool-worker crash child exited before marker %s: %v", marker, err)
		case <-timer.C:
			t.Fatalf("timed out waiting for tool-worker crash marker %s", marker)
		case <-ticker.C:
		}
	}
}

// Each crash/cleanup fixture supplies the same explicit state required by the
// production worker. Child processes inherit it without touching host config.
func configureCrashBuilderState(t *testing.T) {
	t.Helper()
	t.Setenv("BUILDX_CONFIG", t.TempDir())
	t.Setenv("BUILDX_BUILDER", "default")
}
