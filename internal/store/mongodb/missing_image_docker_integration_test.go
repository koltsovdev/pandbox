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
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/koltsovdev/pandbox/internal/credentials"
	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/session"
	"github.com/koltsovdev/pandbox/internal/tools"
)

// A disposable image removal models an external loss on the actual Engine.
// Reprobe and verification use the production read path. The replacement
// builder supplies a small local fixture image through the normal queue.
func TestCapabilityMissingImagesRecoverOnDocker(t *testing.T) {
	if os.Getenv("PANDBOX_TOOL_WORKER_CRASH_TESTS") != "1" || os.Getenv("PANDBOX_REAL_TOOL_WORKER_CRASH_TESTS") != "1" {
		t.Skip("real Docker tool-worker tests are disabled")
	}
	base := os.Getenv("PANDBOX_TEST_SANDBOX_IMAGE")
	if base == "" || os.Getenv("MONGO_TEST_URI") == "" {
		t.Fatal("PANDBOX_TEST_SANDBOX_IMAGE and MONGO_TEST_URI are required")
	}
	engine := dockerRetentionEngine(t)
	baseID := dockerRetentionRun(t, "image", "inspect", "--format", "{{.Id}}", base)
	config := tools.ServiceConfig{BaseImage: baseID, Platform: engine.Platform, RecipeRevision: tools.CurrentRecipeRevision}
	labels := ciToolImageLabels()
	seed := dockerRetentionRun(t, append(append([]string{"create"}, dockerRetentionLabels("--label", labels)...), base, "true")...)
	t.Cleanup(func() { _, _ = exec.Command("docker", "rm", "-f", seed).CombinedOutput() })

	for _, referenced := range []bool{false, true} {
		name := "orphan"
		if referenced {
			name = "current_desired_profile"
		}
		t.Run(name, func(t *testing.T) {
			store, ctx, uri := catalogIntegrationStore(t)
			now := time.Now().UTC().Truncate(time.Millisecond)
			builder := &missingImageFixtureBuilder{reader: tools.BuildxBuilder{EngineID: engine.EngineID}}
			release := tools.ComponentRelease{Version: "0.160.0", Backend: "npm:@openai/codex", SourceIdentity: "fixture-codex", Integrity: "sha512-fixture"}
			installer, err := tools.WorkspaceInstallerIdentity(engine.Platform)
			if err != nil {
				t.Fatal(err)
			}
			resolution := environment.Resolution{ResolvedAt: now, Platform: engine.Platform, BaseImage: baseID,
				BuildContract: tools.WorkspaceBuildContract(), InstallerIdentity: installer,
				BuildInputDigest: fmt.Sprintf("%x", sha256.Sum256([]byte("frozen-fixture-input"))),
				Tools: []environment.Tool{{ID: "codex", Version: release.Version, Backend: release.Backend,
					SourceIdentity: release.SourceIdentity, SourceDigest: release.Integrity}}, Services: []environment.Service{}}
			resolution.WorkspaceBuildKey, resolution.EnvironmentFingerprint, err = resolution.Identity()
			if err != nil {
				t.Fatal(err)
			}
			standalone := tools.Release{Tool: "codex", Version: release.Version, SourceIdentity: release.SourceIdentity,
				SourceURL: "https://example.invalid/codex", Integrity: release.Integrity}
			key := resolution.WorkspaceBuildKey
			if !referenced {
				key = tools.BuildKey(standalone, config)
			}
			old := missingImageFixtureAttempt(t, store, labels, engine, seed, key, "old")
			frozen := *old.Candidate
			resolution.LocalImage, resolution.WorkspaceImage, resolution.ArtifactGeneration = frozen, frozen.ImageID, 1
			record := tools.Artifact{
				BuildKey: key, Kind: tools.ArtifactWorkspaceEnvironment,
				Status: tools.ArtifactReady, Stage: "verified", Generation: 1,
				Platform: engine.Platform, BaseImage: baseID, Environment: &resolution, Attempt: old,
				LocalImage: frozen, Image: frozen.ImageID, BuildInputDigest: resolution.BuildInputDigest,
				BuildInput: []byte("frozen-fixture-input"), CycleStartedAt: now, CycleDeadline: now.Add(time.Hour),
				CreatedAt: now, UpdatedAt: now, ProbeProfile: tools.CodexProbeProfileV3, CapabilityRetryPending: true,
			}
			if !referenced {
				record.Kind, record.Environment = "", nil
				record.Tool, record.Version, record.RecipeRevision = standalone.Tool, standalone.Version, config.RecipeRevision
				record.SourceIdentity, record.SourceURL, record.Integrity = standalone.SourceIdentity, standalone.SourceURL, standalone.Integrity
			}
			record.Evidence = missingImageFixtureProof(record, frozen, true)
			if _, err := store.database.Collection(ToolArtifactsCollection).InsertOne(ctx, record); err != nil {
				t.Fatal(err)
			}
			if referenced {
				builder.replacement = *missingImageFixtureAttempt(t, store, labels, engine, seed, record.BuildKey, "replacement").Candidate
			}

			newWorker := func(repository *Store, probe func(context.Context, environment.ProbeRequest) (environment.ProbeResult, error)) *tools.Worker {
				w, err := tools.NewWorker(repository, []tools.ReleaseProvider{toolWorkerProvider{}}, builder,
					tools.WorkerConfig{BuildTimeout: time.Minute, PollEvery: 25 * time.Millisecond, Service: config, EnvironmentProbe: probe})
				if err != nil {
					t.Fatal(err)
				}
				return w
			}
			var profile environment.Profile
			var frozenSession session.Record
			var binding credentials.ImageBinding
			if referenced {
				key := config.ComponentKey("tools", "codex")
				requestCatalog(t, store, ctx, key, tools.CatalogRequest{Action: "ensure"}, now)
				claim := claimCatalog(t, store, ctx, key, "fixture-catalog", now)
				if applied, err := store.PublishComponentCatalogChunk(ctx, claim, tools.CatalogChunk{Releases: []tools.ComponentRelease{release},
					Continuation: tools.CatalogContinuation{Releases: []tools.ComponentRelease{release}},
					Latest:       &tools.ComponentLatest{Release: release, ObservedAt: now, ValidUntil: now.Add(time.Hour)}, Complete: true}, now); err != nil || !applied {
					t.Fatalf("catalog fixture: %t %v", applied, err)
				}
				profile = environment.Profile{ID: "desired-missing", Name: "Missing prepared workspace", OwnerID: "owner", Revision: 1,
					Definition: environment.Definition{Tools: []environment.ToolChoice{{ID: "codex", Selector: environment.Selector{Kind: environment.SelectExact, Version: release.Version}}}, Services: []environment.ServiceChoice{}},
					CreatedAt:  now, UpdatedAt: now}
				if err := store.CreateEnvironmentProfile(ctx, profile); err != nil {
					t.Fatal(err)
				}
				if applied, err := store.SetEnvironmentDesiredCAS(ctx, profile.ID, profile.Revision, resolution, now); err != nil || !applied {
					t.Fatalf("desired fixture: %t %v", applied, err)
				}
				if applied, err := store.CompleteEnvironmentResolutionCAS(ctx, profile.ID, profile.Revision, resolution.EnvironmentFingerprint, resolution, now); err != nil || !applied {
					t.Fatalf("ready fixture: %t %v", applied, err)
				}
				frozenSession = session.Record{ID: "frozen", OwnerID: profile.OwnerID, IdempotencyKey: "frozen-workspace", RequestFingerprint: resolution.EnvironmentFingerprint,
					Status: session.StateProvisioning, ProfileID: profile.ID, ProfileRevision: profile.Revision, SandboxImage: frozen.ImageID,
					Environment: &resolution, Capabilities: []string{}, Tools: []session.Tool{{Name: "codex", Version: release.Version, RequestedVersion: release.Version}},
					Lifecycle: session.NewLifecycle("frozen", now), CreatedAt: now, UpdatedAt: now}
				if _, outcome, err := store.InsertSessionIntentRecord(ctx, frozenSession, 2); err != nil || outcome != session.LifecycleApplied {
					t.Fatalf("frozen session fixture: %v %v", outcome, err)
				}
				frozenSession, err = store.SessionByID(ctx, frozenSession.ID)
				if err != nil {
					t.Fatal(err)
				}
				binding = credentials.ImageBinding{Artifact: artifact.Ref{BuildKey: record.BuildKey, LocalImage: frozen, Generation: 1}, Holder: "fixture"}
				if inserted, err := store.InsertCredential(ctx, credentials.Record{ID: "codex:fixture", OwnerID: profile.OwnerID,
					Kind: "codex", Name: "Fixture", Ciphertext: []byte("fixture"), CreatedAt: now, UpdatedAt: now, ImageBinding: &binding}); err != nil || !inserted {
					t.Fatalf("frozen credential fixture: %t %v", inserted, err)
				}
			}

			dockerRetentionRun(t, "image", "rm", old.Locator)
			err = newWorker(store, nil).BuildOne(ctx)
			requested := readArtifact(t, store, record.BuildKey)
			if err == nil || !requested.VerificationRequested || requested.Status != tools.ArtifactReady || requested.CapabilityRetryClaimant != "" || builder.builds.Load() != 0 {
				t.Fatalf("reprobe did not transfer missing image to verification: %+v %v", requested, err)
			}

			// A new worker and store take over the existing request.
			replacement, err := Open(ctx, uri)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = replacement.Close(context.Background()) })
			worker := newWorker(replacement, nil)
			err = worker.BuildOne(ctx)
			evicted := readArtifact(t, replacement, record.BuildKey)
			if err == nil || !evicted.Evicted() || evicted.Eviction.Reason != "image_missing" || evicted.LocalImage != (artifact.LocalImage{}) ||
				evicted.Eviction.LocalImage != frozen || evicted.CapabilityRetryPending || evicted.CleanupPending || builder.builds.Load() != 0 {
				t.Fatalf("recovered verification did not release the missing generation: %+v %v", evicted, err)
			}
			if !referenced {
				for range 4 {
					if err := worker.BuildOne(ctx); err != nil {
						t.Fatal(err)
					}
				}
				if state := readArtifact(t, replacement, record.BuildKey); !state.Evicted() || state.Generation != 1 || builder.builds.Load() != 0 || builder.reprobes.Load() != 1 {
					t.Fatalf("an orphan reentered the queue or retry loop: %+v", state)
				}
				return
			}
			if got, err := replacement.EnvironmentProfileForAdmission(ctx, profile.OwnerID, profile.ID); err != nil || got.Ready != nil {
				t.Fatalf("the missing Ready was admitted: %+v %v", got.Ready, err)
			}

			probe := func(ctx context.Context, request environment.ProbeRequest) (environment.ProbeResult, error) {
				a, err := replacement.Artifact(ctx, request.Artifact.BuildKey)
				if err != nil {
					return environment.ProbeResult{}, err
				}
				p, err := replacement.EnvironmentProfileForAdmission(ctx, profile.OwnerID, profile.ID)
				if err != nil {
					return environment.ProbeResult{}, err
				}
				if p.Ready != nil || p.Desired == nil || request.Artifact.Generation != 2 || request.Artifact.LocalImage != builder.replacement {
					return environment.ProbeResult{}, errors.New("confirmation did not receive the new, still-unpublished generation")
				}
				result, err := tools.BindEnvironmentProbe(request, *p.Desired, a)
				if err != nil {
					return environment.ProbeResult{}, err
				}
				create := append([]string{"create"}, dockerRetentionLabels("--label", labels)...)
				id, err := exec.CommandContext(ctx, "docker", append(create, a.LocalImage.ImageID, "true")...).Output()
				if err != nil {
					return environment.ProbeResult{}, err
				}
				cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				defer cancel()
				if err := exec.CommandContext(cleanup, "docker", "rm", strings.TrimSpace(string(id))).Run(); err != nil {
					return environment.ProbeResult{}, err
				}
				published, err := replacement.CompleteEnvironmentResolutionCAS(ctx, p.ID, p.Revision, request.Fingerprint, result, time.Now().UTC())
				return environment.ProbeResult{Published: published}, err
			}
			runCtx, stop := context.WithCancel(ctx)
			done := make(chan error, 1)
			worker = newWorker(replacement, probe)
			go func() { done <- worker.Run(runCtx) }()
			defer func() { stop(); <-done }()
			deadline := time.Now().Add(12 * time.Second)
			for {
				p, err := replacement.EnvironmentProfileForAdmission(ctx, profile.OwnerID, profile.ID)
				if err == nil && p.Ready != nil && p.Ready.ArtifactGeneration == 2 && p.Ready.LocalImage == builder.replacement {
					break
				}
				if time.Now().After(deadline) {
					state := readArtifact(t, replacement, record.BuildKey)
					t.Fatalf("current Desired did not recover and promote: generation=%d status=%s stage=%s builds=%d profile_work=%+v error=%v",
						state.Generation, state.Status, state.Stage, builder.builds.Load(), p.Work, err)
				}
				time.Sleep(50 * time.Millisecond)
			}
			after, err := replacement.SessionByID(ctx, frozenSession.ID)
			if err != nil || !reflect.DeepEqual(after, frozenSession) || builder.builds.Load() != 1 {
				t.Fatalf("recovery changed the frozen session or repeated preparation: %+v %v", after, err)
			}
			credential, err := replacement.CredentialByID(ctx, "codex:fixture")
			if err != nil || credential.ImageBinding == nil || *credential.ImageBinding != binding {
				t.Fatalf("recovery changed the frozen credential binding: %+v %v", credential.ImageBinding, err)
			}
		})
	}
}

func missingImageFixtureAttempt(t *testing.T, store *Store, labels map[string]string, engine artifact.LocalImage, seed, key, label string) *tools.MaterializationAttempt {
	t.Helper()
	id := fmt.Sprintf("%x", sha256.Sum256([]byte(store.database.Name()+"/"+key+"/"+label)))
	locator := "pandbox-artifact:" + id
	args := append([]string{"commit"}, dockerRetentionLabels("--change", labels)...)
	args = append(args, "--change", "LABEL io.pandbox.artifact-attempt="+id)
	dockerRetentionRun(t, append(args, seed, locator)...)
	t.Cleanup(func() { _, _ = exec.Command("docker", "image", "rm", locator).CombinedOutput() })
	engine.ImageID = dockerRetentionRun(t, "image", "inspect", "--format", "{{.Id}}", locator)
	return &tools.MaterializationAttempt{ID: id, Locator: locator, EngineID: engine.EngineID, Generation: 1,
		Claimant: "fixture", Dispatched: true, Finished: true, Candidate: &engine}
}

type missingImageFixtureBuilder struct {
	reader      tools.BuildxBuilder
	replacement artifact.LocalImage
	builds      atomic.Int64
	reprobes    atomic.Int64
}

func (b *missingImageFixtureBuilder) ReprobeCapabilities(ctx context.Context, a tools.Artifact) (string, error) {
	b.reprobes.Add(1)
	return b.reader.ReprobeCapabilities(ctx, a)
}

func (b *missingImageFixtureBuilder) VerifyArtifact(ctx context.Context, a tools.Artifact) error {
	return b.reader.VerifyArtifact(ctx, a)
}

func (b *missingImageFixtureBuilder) Build(_ context.Context, a tools.Artifact) (string, string, error) {
	b.builds.Add(1)
	if b.replacement.ImageID == "" {
		return "", "", errors.New("orphan unexpectedly reached the builder")
	}
	return b.replacement.ImageID, missingImageFixtureProof(a, b.replacement, false), nil
}

func missingImageFixtureProof(a tools.Artifact, local artifact.LocalImage, pending bool) string {
	verified := tools.CapabilityResult{Status: tools.CapabilityVerified}
	observer := tools.CapabilityResult{Status: tools.CapabilityUnsupported, ReasonCode: "fixture_role_unavailable"}
	if pending {
		observer.Status = tools.CapabilityProbeError
	}
	codex := tools.CodexCapabilityReport{ManagedExec: verified, PlainTUI: verified, AppServer: verified, AuthOwner: verified, Observer: observer}
	proof := tools.ArtifactEvidence{SchemaVersion: tools.CapabilityEvidenceVersion,
		ProbeProfile: tools.CodexProbeProfileV3, Codex: &codex, Image: local.ImageID, LocalImage: local,
		Kind: a.Kind, BuildKey: a.BuildKey, Platform: a.Platform, BaseImage: a.BaseImage, BuildInputDigest: a.BuildInputDigest,
		Tool: a.Tool, Version: a.Version, RecipeRevision: a.RecipeRevision, SourceIdentity: a.SourceIdentity, SourceIntegrity: a.Integrity}
	if a.Environment != nil {
		profile := `{"uid":1000,"path":"/usr/bin:/bin","environment":{}}`
		tool := a.Environment.Tools[0]
		proof.BuildContract, proof.EnvironmentFingerprint = a.Environment.BuildContract, a.Environment.EnvironmentFingerprint
		proof.Workspace = &tools.WorkspaceVerification{Image: local.ImageID, Platform: local.Platform, ProfileJSON: profile,
			ProfileDigest: fmt.Sprintf("%x", sha256.Sum256([]byte(profile))), Checks: []tools.WorkspaceCheck{
				{ID: "process-profile", Component: "Process profile", Status: tools.CapabilityVerified},
				{ID: "installed:codex", Component: "codex", Version: tool.Version, Backend: tool.Backend, Command: "codex", Status: tools.CapabilityVerified},
			}}
	}
	result, _ := json.Marshal(proof)
	return string(result)
}
