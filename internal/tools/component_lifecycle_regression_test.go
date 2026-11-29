package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/environment"
)

func fixtureServiceTag(version, digest string) map[string]any {
	return map[string]any{"name": version, "digest": "sha256:" + strings.Repeat(digest, 64), "images": []map[string]string{{"os": "linux", "architecture": "amd64", "digest": "sha256:" + strings.Repeat("b", 64)}}}
}
func TestComponentDiscoveryPartialFailureKeepsIndependentLatest(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		switch {
		case strings.HasSuffix(r.URL.Path, "/latest"):
			json.NewEncoder(w).Encode(fixtureServiceTag("latest", "a"))
		case strings.HasSuffix(r.URL.Path, "/8.0.4"):
			json.NewEncoder(w).Encode(fixtureServiceTag("8.0.4", "a"))
		case r.URL.Query().Get("page") == "2":
			http.Error(w, "provider denied secret details", http.StatusForbidden)
		default:
			json.NewEncoder(w).Encode(map[string]any{"results": []any{fixtureServiceTag("8", "a"), fixtureServiceTag("8.0", "a"), fixtureServiceTag("8.0.4", "a")}, "next": "?page=2"})
		}
	}))
	defer server.Close()
	now := time.Now()
	key := ServiceConfig{Platform: "linux/amd64"}.ComponentKey("services", "mongo")
	adapter := ServiceImageResolver{Endpoint: server.URL, Client: server.Client()}
	first, err := adapter.DiscoverComponentChunk(context.Background(), ComponentCatalog{Key: key}, now)
	if err != nil || first.Complete || first.Latest == nil || first.Latest.Release.Version != "8.0.4" || len(first.Releases) != 1 {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	second, err := adapter.DiscoverComponentChunk(context.Background(), ComponentCatalog{Key: key, Latest: first.Latest, Releases: first.Releases, Refresh: CatalogRefresh{Continuation: first.Continuation}}, now.Add(time.Second))
	var denied *ProviderError
	if !errors.As(err, &denied) || denied.Failure.HTTPStatus != 403 || denied.Failure.Code != "upstream_denied" || denied.Failure.Retryable || second.Continuation.Page != 1 || !reflect.DeepEqual(second.Continuation.Releases, first.Releases) {
		t.Fatalf("second=%+v error=%v", second, err)
	}
	if calls.Load() != 6 {
		t.Fatalf("upstream calls=%d", calls.Load())
	}
	t.Log("component-provider-partial: PASS; Latest verified before page2; HTTP403 retained cursor and exact data")
}

func TestComponentDiscoveryFinalCheckResumesWithoutPageRestart(t *testing.T) {
	var pageCalls, aliasCalls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/latest"):
			aliasCalls++
			if aliasCalls == 2 {
				http.Error(w, "temporary", http.StatusServiceUnavailable)
				return
			}
			json.NewEncoder(w).Encode(fixtureServiceTag("latest", "a"))
		case strings.HasSuffix(r.URL.Path, "/8.0.4"):
			json.NewEncoder(w).Encode(fixtureServiceTag("8.0.4", "a"))
		default:
			pageCalls++
			json.NewEncoder(w).Encode(map[string]any{"results": []any{fixtureServiceTag("8.0.4", "a")}, "next": nil})
		}
	}))
	defer server.Close()
	adapter := ServiceImageResolver{Endpoint: server.URL}
	c := ComponentCatalog{Key: ServiceConfig{}.ComponentKey("services", "mongo")}
	first, err := adapter.DiscoverComponentChunk(context.Background(), c, time.Now())
	if err == nil || !first.Continuation.ScanComplete {
		t.Fatalf("checkpoint=%+v,%v", first, err)
	}
	c.Refresh.Continuation = first.Continuation
	second, err := adapter.DiscoverComponentChunk(context.Background(), c, time.Now())
	if err != nil || !second.Complete || second.Latest == nil || pageCalls != 1 {
		t.Fatalf("resume=%+v,%v page calls=%d", second, err, pageCalls)
	}
}

func TestComponentDiscoveryRejectsOriginCyclesPlatformsAndAliasDrift(t *testing.T) {
	for _, scenario := range []string{"foreign_cursor", "cursor_cycle", "platform", "alias_drift", "record_limit"} {
		t.Run(scenario, func(t *testing.T) {
			aliasCalls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/latest") {
					aliasCalls++
					tag := fixtureServiceTag("latest", "a")
					if scenario == "platform" {
						tag["images"] = []any{}
					}
					if scenario == "alias_drift" && aliasCalls > 1 {
						tag = fixtureServiceTag("latest", "c")
					}
					json.NewEncoder(w).Encode(tag)
					return
				}
				if strings.HasSuffix(r.URL.Path, "/8.0.4") {
					json.NewEncoder(w).Encode(fixtureServiceTag("8.0.4", "a"))
					return
				}
				json.NewEncoder(w).Encode(map[string]any{"results": []any{fixtureServiceTag("8.0.4", "a")}, "next": nil})
			}))
			defer server.Close()
			c := ComponentCatalog{Key: ServiceConfig{}.ComponentKey("services", "mongo")}
			switch scenario {
			case "foreign_cursor":
				c.Refresh.Continuation.Next = "https://different.invalid/v2/repositories/library/mongo/tags"
			case "cursor_cycle":
				c.Refresh.Continuation.Next = server.URL + "/v2/repositories/library/mongo/tags?page=2"
				c.Refresh.Continuation.Visited = []string{c.Refresh.Continuation.Next}
			case "record_limit":
				for i := range CatalogMaxRecords + 1 {
					c.Refresh.Continuation.Releases = append(c.Refresh.Continuation.Releases, ComponentRelease{Version: fmt.Sprintf("1.0.%d", i)})
				}
			}
			chunk, err := (ServiceImageResolver{Endpoint: server.URL}).DiscoverComponentChunk(context.Background(), c, time.Now())
			if err == nil || chunk.Latest != nil || chunk.Complete {
				t.Fatalf("invalid source published: %+v,%v", chunk, err)
			}
		})
	}
}

func TestArtifactExecutionSharedFailureClassification(t *testing.T) {
	cases := []struct {
		name, output, stage string
		class               FailureClass
		code                string
	}{
		{"push refused", "failed to push registry.example/tool: connect: connection refused", "build_push", FailureInfrastructure, "registry_unavailable"},
		{"pull refused", "dial tcp: connection refused", "digest_pull", FailureInfrastructure, "registry_unavailable"},
		{"tls", "x509: certificate signed by unknown authority", "digest_pull", FailureConfiguration, "registry_tls_failed"},
		{"auth", "unauthorized: authentication required", "digest_pull", FailureConfiguration, "registry_auth_failed"},
		{"upstream npm", "registry.npmjs.org: connect: connection refused", "build_push", FailureInfrastructure, "build_dependency_unavailable"},
		{"upstream hub", "failed to resolve source metadata: registry-1.docker.io: connection refused", "build_push", FailureInfrastructure, "build_dependency_unavailable"},
		{"recipe", "process did not complete successfully: exit code 2", "build_push", FailureBuild, "build_recipe_failed"},
		{"unknown", "unexpected stop", "build_push", FailureBuild, "build_failure_unknown"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, kind := range []string{ArtifactWorkspaceEnvironment, "tool"} {
				err := classifyArtifactExecution(errors.New(kind+" stopped"), []byte(tc.output), tc.stage, nil)
				var failure *ClassifiedError
				if !errors.As(err, &failure) || failure.Class != tc.class || failure.Code != tc.code {
					t.Fatalf("%s = %v", kind, err)
				}
			}
		})
	}
	// A proven source failure still wins over the outer attempt timeout.
	err := classifyArtifactExecution(context.DeadlineExceeded, []byte("failed to push: connection refused"), "build_push", context.DeadlineExceeded)
	var typed *ClassifiedError
	if !errors.As(err, &typed) || typed.Code != "registry_unavailable" {
		t.Fatal(err)
	}
	condition := (&Worker{configurationFingerprint: "test"}).condition(&ClassifiedError{Class: FailureConfiguration, Code: "registry_tls_failed"}, time.Now(), time.Second)
	if !errors.As(blockedCondition("builder", condition, true), &typed) || typed.Class != FailureConfiguration {
		t.Fatal("cached condition lost class")
	}
	if condition.PublicAt(time.Now().Add(time.Minute)).Status != "unknown" {
		t.Fatal("expired dependency treated as ready")
	}
	t.Log("artifact-execution-classification: PASS; tool/workspace equal; source registry negative controls preserved")
}

func TestBuildxProgressUsesStartedPushAndBoundsMalformedEvents(t *testing.T) {
	stages := []string{}
	ctx := context.WithValue(context.Background(), progressContextKey{}, buildProgressSink(func(stage string) error { stages = append(stages, stage); return nil }))
	p := buildxProgressParser{ctx: ctx}
	for _, event := range []string{
		`{malformed}`,
		`{"vertexes":[{"name":"exporting layers","cached":true,"started":"2026-10-03T00:00:00Z"}]}`,
		`{"statuses":[{"name":"exporting layers","completed":"2026-10-03T00:00:00Z"}]}`,
		`{"vertexes":[{"name":"exporting to image","started":"2026-10-03T00:00:00Z"}]}`,
		strings.Repeat("x", 100<<10),
		`{"statuses":[{"id":"exporting layers","started":"2026-10-03T00:00:00Z"}]}`,
		`{"vertexes":[{"name":"exporting config","started":"2026-10-03T00:00:01Z"}]}`,
	} {
		bytes := []byte(event + "\n")
		mid := len(bytes) / 2
		p.Write(bytes[:mid])
		p.Write(bytes[mid:])
	}
	if !reflect.DeepEqual(stages, []string{"materializing"}) || len(p.pending) > 64<<10 {
		t.Fatalf("stages=%v pending=%d", stages, len(p.pending))
	}
}

func TestCatalogRetryAfterIsNotShortenedAndAutomaticPolicyIsFinite(t *testing.T) {
	p := DefaultCatalogRetryPolicy()
	p.Random = func() float64 { return 0 }
	if p.Delay(1, 10*time.Minute) != 10*time.Minute {
		t.Fatal("valid provider cooldown shortened")
	}
	if p.MaxFailures != 3 || p.Elapsed != 10*time.Minute {
		t.Fatalf("policy=%+v", p)
	}
}

func TestProfilePreparationProjectionUsesCurrentSharedArtifactAndActualSteps(t *testing.T) {
	now := time.Now().UTC()
	definition := environment.Definition{Tools: []environment.ToolChoice{}, Services: []environment.ServiceChoice{}}
	resolution := environment.Resolution{Platform: DefaultPlatform, BaseImage: "base", BuildInputDigest: "inputs", Tools: []environment.Tool{}, Services: []environment.Service{}}
	resolution.WorkspaceBuildKey, resolution.EnvironmentFingerprint, _ = resolution.Identity()
	profile := environment.Profile{ID: "profile", Revision: 2, Definition: definition, Desired: &resolution, Status: "preparing", UpdatedAt: now.Add(-time.Minute)}
	lease := now.Add(time.Minute)
	artifact := Artifact{LeaseExpiresAt: &lease, Kind: ArtifactWorkspaceEnvironment, BuildKey: resolution.WorkspaceBuildKey, Platform: resolution.Platform, BuildInputDigest: resolution.BuildInputDigest, Environment: &resolution, Status: ArtifactBuilding, Generation: 3, ExecutionAttempts: 2, Progress: &ArtifactProgress{Stage: "materializing", Revision: 7, StageStartedAt: now.Add(-time.Second)}}
	worker := WorkerState{HeartbeatAt: now, Materializer: &WorkerCondition{Status: "blocked", Code: "registry_unavailable", ValidUntil: now.Add(time.Second)}}
	for _, tc := range []struct{ status, stage, state string }{{ArtifactBuilding, "materializing", "running"}, {ArtifactQueued, "dependency_check", "blocked"}, {ArtifactFailed, "failed", "failed"}, {ArtifactReady, "ready", "queued"}} {
		a := artifact
		a.Status = tc.status
		a.Progress.Stage = tc.stage
		a.Stage = tc.stage
		a.UpdatedAt = now.Add(-time.Minute)
		p := ProjectProfilePreparation(profile, &a, nil, worker, now)
		if p.Preparation.State != tc.state || p.Preparation.Percentage != nil || p.ReadyForCreate(now) {
			t.Fatalf("%s=%+v", tc.status, p)
		}
	}
	mismatch := artifact
	mismatch.BuildKey = "unrelated"
	if p := ProjectProfilePreparation(profile, &mismatch, nil, worker, now); p.Preparation.State != "unknown" {
		t.Fatalf("foreign artifact=%+v", p)
	}
	// Different service fingerprints legitimately share the same workspace.
	own := resolution
	own.Services = []environment.Service{{ID: "redis", Version: "8.0.4", Image: "redis@sha256:x"}}
	own.WorkspaceBuildKey, own.EnvironmentFingerprint, _ = own.Identity()
	profile.Desired = &own
	if p := ProjectProfilePreparation(profile, &artifact, nil, worker, now); p.Preparation.State != "running" || p.Preparation.DesiredFingerprint != own.EnvironmentFingerprint {
		t.Fatal("service profile lost shared artifact")
	}
	artifact.Status = ArtifactReady
	profile.Work = &environment.PreparationWork{Stage: "service_images", Target: own.EnvironmentFingerprint, Phase: "failed", Fence: 4, Attempts: 3, Reason: "Service image unavailable", ReasonCode: "service_pull_failed", UpdatedAt: now.Add(-time.Minute)}
	if p := ProjectProfilePreparation(profile, &artifact, nil, worker, now); p.Preparation.State != "failed" || p.Preparation.Stage != "service_images" || !p.Preparation.CanRetry || p.Preparation.Attempt != 3 || p.Preparation.WorkFence != 4 {
		t.Fatalf("hidden service failure=%+v", p.Preparation)
	}
	profile.Ready = &own
	profile.Ready.WorkspaceImage = "sha256:" + strings.Repeat("a", 64)
	profile.Ready.LocalImage = localTestImage(profile.Ready.WorkspaceImage)
	profile.Status = "ready"
	if p := ProjectProfilePreparation(profile, &artifact, nil, worker, now); p.Preparation.State != "ready" || !p.ReadyForCreate(now) {
		t.Fatal("global registry outage disabled frozen ready Exact")
	}
	t.Log("profile-preparation-progress: PASS; current identity, shared workspace, proven stages, finite service failure and Exact readiness")
}

func TestProfileCatalogPreparationReportsLogicalAttemptsAndExpiredClaims(t *testing.T) {
	now := time.Now().UTC()
	start, progress, lease := now.Add(-time.Minute), now.Add(-time.Second), now.Add(time.Minute)
	profile := environment.Profile{ID: "profile", Revision: 1, Definition: environment.Definition{Tools: []environment.ToolChoice{{ID: "go", Selector: environment.Selector{Kind: environment.SelectLatest}}}}}
	worker := WorkerState{HeartbeatAt: now}
	refresh := CatalogRefresh{Phase: CatalogRunning, Generation: 1, Fence: 8, Attempts: 8, StartedAt: start, ServedAt: progress, LeaseUntil: &lease}
	project := func() *environment.Preparation {
		return ProjectProfilePreparation(profile, nil, map[string]ComponentCatalog{"tools:go": {Refresh: refresh}}, worker, now).Preparation
	}
	p := project()
	if p.State != "running" || p.Stage != "resolving_versions" || p.Attempt != 1 || p.MaxAttempts != 3 || p.ProgressRevision != 8 || p.StageStartedAt == nil || !p.StageStartedAt.Equal(start) || p.LastProgressAt == nil || !p.LastProgressAt.Equal(progress) {
		t.Fatalf("chunk count misrepresented as attempts: %+v", p)
	}
	lease = now.Add(-time.Second)
	if p := project(); p.State != "unknown" || p.ReasonCode != "catalog_lease_expired" {
		t.Fatalf("expired claim reported running: %+v", p)
	}
	retry := now.Add(time.Minute)
	refresh.Phase, refresh.Failures, refresh.NextAttemptAt = CatalogRetryWait, 2, &retry
	refresh.Failure = &CatalogFailure{Code: "upstream_unavailable", Message: "Version provider unavailable.", OccurredAt: now}
	if p := project(); p.State != "retry_wait" || p.Attempt != 2 || p.NextAttemptAt == nil || !p.NextAttemptAt.Equal(retry) || p.LastProgressAt == nil || !p.LastProgressAt.Equal(now) {
		t.Fatalf("retry facts missing: %+v", p)
	}
}

func TestProfileCatalogRetryUsesAllUnresolvedCooldownsAndIgnoresSavedExact(t *testing.T) {
	now := time.Now().UTC()
	later, earlier := now.Add(time.Minute), now.Add(-time.Minute)
	profile := environment.Profile{ID: "profile", Revision: 1, Work: &environment.PreparationWork{Phase: "idle", Fence: 9}, Definition: environment.Definition{Tools: []environment.ToolChoice{
		{ID: "go", Selector: environment.Selector{Kind: environment.SelectLatest}},
		{ID: "node", Selector: environment.Selector{Kind: environment.SelectLatest}},
		{ID: "python", Selector: environment.Selector{Kind: environment.SelectExact, Version: "3.13.0"}},
	}}}
	failed := func(code string, retry *time.Time) ComponentCatalog {
		return ComponentCatalog{Refresh: CatalogRefresh{Phase: CatalogFailed, Generation: 2, Failures: 1, NextAttemptAt: retry, Failure: &CatalogFailure{Code: code, Message: code}}}
	}
	saved := failed("saved-refresh-failed", &later)
	saved.Releases = []ComponentRelease{{Version: "3.13.0", Backend: "python", SourceIdentity: "python@3.13.0"}}
	catalogs := map[string]ComponentCatalog{"tools:go": failed("go-failed", &earlier), "tools:node": failed("node-failed", &later), "tools:python": saved}
	for i := 0; i < 100; i++ {
		p := ProjectProfilePreparation(profile, nil, catalogs, WorkerState{HeartbeatAt: now}, now).Preparation
		if p.State != "failed" || p.CanRetry || p.ReasonCode != "node-failed" || p.RetryAvailableAt == nil || !p.RetryAvailableAt.Equal(later) || len(p.CatalogGenerations) != 2 || p.CatalogGenerations["tools:python"] != 0 || p.WorkFence != 0 {
			t.Fatalf("non-deterministic or inapplicable Retry: %+v", p)
		}
	}
	p := ProjectProfilePreparation(profile, nil, catalogs, WorkerState{HeartbeatAt: later}, later).Preparation
	if !p.CanRetry || p.Attempt != 1 {
		t.Fatalf("expired cooldown did not permit Retry: %+v", p)
	}
	profile.Status, profile.Failure = "failed", "Exact release was not found."
	p = ProjectProfilePreparation(profile, nil, nil, WorkerState{HeartbeatAt: now}, now).Preparation
	if p.Stage != "resolving_versions" {
		t.Fatalf("resolution failure invented input freezing: %+v", p)
	}
}
