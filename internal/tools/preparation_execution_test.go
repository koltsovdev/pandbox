package tools

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/environment"
)

func TestCoreHTTPProviderPreservesDeniedRateLimitAndInvalidMetadata(t *testing.T) {
	for _, kind := range []string{"codex", "gitlab-cli"} {
		for _, tc := range []struct {
			status     int
			body, code string
			retry      bool
		}{{403, "secret", "upstream_denied", false}, {429, "limited", "upstream_rate_limited", true}, {503, "failure", "upstream_unavailable", true}, {200, "invalid json", "invalid_metadata", false}} {
			t.Run(kind+"/"+tc.code, func(t *testing.T) {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Retry-After", "300")
					w.WriteHeader(tc.status)
					w.Write([]byte(tc.body))
				}))
				defer server.Close()
				var provider ReleaseProvider = NewCodexProvider(server.URL)
				if kind == "gitlab-cli" {
					provider = NewGitLabCLIProvider(server.URL)
				}
				_, _, err := provider.Discover(t.Context())
				var typed *ProviderError
				if !errors.As(err, &typed) || typed.Failure.Code != tc.code || typed.Failure.Retryable != tc.retry {
					t.Fatalf("classification=%v", err)
				}
				if tc.status != 200 && typed.Failure.HTTPStatus != tc.status {
					t.Fatal("HTTP status was lost")
				}
				if tc.status == 429 && typed.Failure.RetryAfter != 5*time.Minute {
					t.Fatal("Retry-After was lost")
				}
			})
		}
	}
}
func TestProductionCatalogSourceConfigurationChangesAuthority(t *testing.T) {
	defaultKey := ServiceConfig{}.ComponentKey("tools", "codex")
	explicit := ServiceConfig{CatalogSources: CatalogSourcesForEndpoints("https://registry.npmjs.org/@openai%2Fcodex", "")}.ComponentKey("tools", "codex")
	changed := ServiceConfig{CatalogSources: CatalogSourcesForEndpoints("https://fixture.example/codex", "")}.ComponentKey("tools", "codex")
	if defaultKey != explicit || defaultKey == changed {
		t.Fatalf("sources: %+v %+v %+v", defaultKey, explicit, changed)
	}
	workerA, _ := NewWorker(workerRepositoryStub{}, []ReleaseProvider{providerStub{}}, builderStub{}, WorkerConfig{Service: ServiceConfig{BaseImage: "base"}})
	workerB, _ := NewWorker(workerRepositoryStub{}, []ReleaseProvider{providerStub{}}, builderStub{}, WorkerConfig{Service: ServiceConfig{BaseImage: "base", CatalogSources: CatalogSourcesForEndpoints("https://fixture.example/codex", "")}})
	if workerA.configurationFingerprint == workerB.configurationFingerprint {
		t.Fatal("provider replacement retained readiness identity")
	}
}

type telemetryFixture struct {
	workerRepositoryStub
	artifact         Artifact
	calls, completed int
	lose             bool
}

func (r *telemetryFixture) ClaimArtifact(context.Context, string, time.Duration) (Artifact, bool, error) {
	return r.artifact, true, nil
}
func (r *telemetryFixture) AdvanceArtifact(context.Context, string, string, int64, string, string) (bool, error) {
	r.calls++
	if r.calls > 1 || !r.lose {
		if r.lose {
			return false, nil
		}
		return false, errors.New("MongoDB temporarily unavailable")
	}
	return true, nil
}
func (r *telemetryFixture) CompleteArtifact(context.Context, string, string, int64, string, string) (bool, error) {
	r.completed++
	return true, nil
}

type telemetryBuilder struct{ calls int }

func (b *telemetryBuilder) Build(ctx context.Context, a Artifact) (string, string, error) {
	b.calls++
	if err := reportBuildProgress(ctx, "materializing"); err != nil {
		return "", "", err
	}
	if err := ctx.Err(); err != nil {
		return "", "", err
	}
	image := "sha256:" + strings.Repeat("a", 64)
	proof := ArtifactEvidence{SchemaVersion: CapabilityEvidenceVersion, LocalImage: localTestImage("sha256:" + strings.Repeat("a", 64)), Image: image, BuildKey: a.BuildKey, Platform: a.Platform, BaseImage: a.BaseImage, RecipeRevision: a.RecipeRevision, SourceIdentity: a.SourceIdentity, SourceIntegrity: a.Integrity, Tool: a.Tool, Version: a.Version}
	data, _ := json.Marshal(proof)
	return image, string(data), nil
}
func TestOptionalProgressFailureDoesNotRepeatBuildAndLostFenceCancels(t *testing.T) {
	for _, lose := range []bool{false, true} {
		t.Run(map[bool]string{false: "Mongo_outage", true: "lost_fence"}[lose], func(t *testing.T) {
			repo := &telemetryFixture{lose: lose, artifact: Artifact{Tool: "gitlab-cli", Version: "1.0.0", BuildKey: strings.Repeat("a", 64), Platform: DefaultPlatform, BaseImage: "base", RecipeRevision: CurrentRecipeRevision, SourceIdentity: "frozen", Integrity: "integrity", Generation: 1}}
			builder := &telemetryBuilder{}
			worker, _ := NewWorker(repo, []ReleaseProvider{providerStub{}}, builder, WorkerConfig{Service: ServiceConfig{BaseImage: "base"}})
			err := worker.BuildOne(t.Context())
			if lose {
				if err == nil || repo.completed != 0 || builder.calls != 0 {
					t.Fatalf("lost fence continued: %v builds=%d completed=%d", err, builder.calls, repo.completed)
				}
			} else if err != nil || builder.calls != 1 || repo.completed != 1 {
				t.Fatalf("telemetry caused repeat or lost outcome: %v builds=%d completed=%d", err, builder.calls, repo.completed)
			}
		})
	}
}

type countingFreezer struct {
	fixedMiseInput
	calls int
}

func (f *countingFreezer) FreezeInput(ctx context.Context, tools []environment.Tool, platform string) (MiseFrozenInput, error) {
	f.calls++
	return f.fixedMiseInput.FreezeInput(ctx, tools, platform)
}

type capacityRecoveryQueue struct {
	*profileArtifactQueue
	blocked bool
}

func (q *capacityRecoveryQueue) EnsureArtifact(ctx context.Context, a Artifact, limit int) (Artifact, bool, error) {
	if q.blocked {
		return Artifact{}, false, ErrPreparationCapacity
	}
	return q.profileArtifactQueue.EnsureArtifact(ctx, a, limit)
}
func TestProfileQueueCapacityRecoveryKeepsFrozenBytes(t *testing.T) {
	base := &profileArtifactQueue{artifacts: map[string]Artifact{}}
	queue := &capacityRecoveryQueue{profileArtifactQueue: base, blocked: true}
	freezer := &countingFreezer{}
	worker := &Worker{repository: queue, id: "worker", now: time.Now, config: WorkerConfig{Service: ServiceConfig{BaseImage: "base", Platform: DefaultPlatform}, Mise: freezer, MaxQueued: 2}}
	store := &profileWorkerStore{queue: base, profile: environment.Profile{ID: "profile", Revision: 1, Definition: environment.Definition{Tools: []environment.ToolChoice{{ID: "go", Selector: environment.Selector{Kind: environment.SelectExact, Version: "1.19.13"}}}}}}
	catalogs := map[string]ComponentCatalog{"tools:go": testComponentCatalog("core:go", "1.19.13", []MiseVersion{{Version: "1.19.13"}}, time.Now())}
	if err := worker.reconcileEnvironmentProfile(t.Context(), store, store.profile, catalogs); err != nil {
		t.Fatal(err)
	}
	if store.profile.Desired == nil || len(store.profile.FrozenInput) == 0 || len(base.artifacts) != 0 {
		t.Fatal("capacity failure lost frozen staging")
	}
	key := store.profile.Desired.WorkspaceBuildKey
	queue.blocked = false
	if err := worker.reconcileEnvironmentProfile(t.Context(), store, store.profile, catalogs); err != nil {
		t.Fatal(err)
	}
	if freezer.calls != 1 || len(base.artifacts) != 1 || len(store.profile.FrozenInput) != 0 || store.profile.Desired.WorkspaceBuildKey != key {
		t.Fatal("recovery refroze or changed accepted inputs")
	}
}

type staleCatalogRetryFixture struct {
	demandCatalogFixture
	environmentProfileWorkerRepository
	profile  environment.Profile
	consumed bool
}

func (r *staleCatalogRetryFixture) ListDesiredEnvironmentProfiles(context.Context) ([]environment.Profile, error) {
	return []environment.Profile{r.profile}, nil
}
func (r *staleCatalogRetryFixture) MarkEnvironmentRetryScheduledCAS(_ context.Context, _ string, _ int64, sequence int64, _ string, _ time.Time) (bool, error) {
	if sequence != r.profile.RetrySequence {
		return false, nil
	}
	r.profile.RetryRequested = false
	r.consumed = true
	return true, nil
}
func (r *staleCatalogRetryFixture) FailEnvironmentResolutionCAS(context.Context, environment.Profile, string, time.Time) (bool, error) {
	return true, nil
}
func TestStaleCatalogRetryIntentDoesNotResetNewFailureOrDisableRetry(t *testing.T) {
	now := time.Now()
	key := ServiceConfig{}.ComponentKey("tools", "go")
	state := ComponentCatalog{Key: key, Refresh: CatalogRefresh{Phase: CatalogFailed, Generation: 2, Failure: &CatalogFailure{Code: "upstream_denied", Message: "Versions could not be refreshed."}}}
	fixture := &staleCatalogRetryFixture{demandCatalogFixture: demandCatalogFixture{catalogs: map[string]ComponentCatalog{key.StorageID(): state}}, profile: environment.Profile{ID: "profile", Revision: 1, Status: "preparing", Work: &environment.PreparationWork{Phase: "idle", Fence: 7}, Definition: environment.Definition{Tools: []environment.ToolChoice{{ID: "go", Selector: environment.Selector{Kind: environment.SelectLatest}}}}}}
	// Retry captures the previous failed generation. Historical completed
	// preparation must not turn a catalog intent into a work-step intent.
	previous := state
	previous.Refresh.Generation = 1
	captured := ProjectProfilePreparation(fixture.profile, nil, map[string]ComponentCatalog{"tools:go": previous}, WorkerState{}, now).Preparation
	if !captured.CanRetry || captured.WorkFence != 0 || captured.ArtifactGeneration != 0 || captured.CatalogGenerations["tools:go"] != 1 {
		t.Fatalf("catalog Retry captured historical work: %+v", captured)
	}
	fixture.profile.RetryRequested, fixture.profile.RetrySequence = true, 1
	fixture.profile.RetryCatalogGenerations = captured.CatalogGenerations
	fixture.profile.RetryWorkFence = captured.WorkFence
	worker := &Worker{repository: fixture, now: func() time.Time { return now }, config: WorkerConfig{Service: ServiceConfig{BaseImage: "base"}}}
	if err := worker.reconcileComponentProfiles(t.Context()); err != nil {
		t.Fatal(err)
	}
	current := fixture.catalogs[key.StorageID()]
	if !fixture.consumed || current.Refresh.Generation != 2 || current.Refresh.Phase != CatalogFailed {
		t.Fatal("stale intent reset failure or remained pending")
	}
	projected := ProjectProfilePreparation(fixture.profile, nil, map[string]ComponentCatalog{"tools:go": current}, WorkerState{}, now)
	if !projected.Preparation.CanRetry {
		t.Fatal("new failed generation cannot be retried")
	}
}

func (r *staleCatalogRetryFixture) Artifact(context.Context, string) (Artifact, error) {
	panic("catalog resolution must not access workspace artifact")
}

func TestBrowserReuseIgnoresSelectorButRequiresSameFrozenInputs(t *testing.T) {
	original := &environment.BrowserChoice{ID: "playwright", Version: "1.55.0", Integrity: "sha512-immutable", Selector: environment.Selector{Kind: environment.SelectLatest}}
	current := *original
	current.Selector = environment.Selector{Kind: environment.SelectExact, Version: original.Version}
	if !sameEnvironmentBrowser(original, &current) {
		t.Fatal("selector triggered a redundant freeze")
	}
	current.Integrity = "sha512-changed"
	if sameEnvironmentBrowser(original, &current) {
		t.Fatal("different immutable inputs reused old lock")
	}
}
