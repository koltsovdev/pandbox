//go:build integration

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/tools"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestComponentCatalogTargetIsolation(t *testing.T) {
	t.Run("tool-target", func(t *testing.T) { testCatalogTargetSurvivesNewCursor(t, "tools", "go", false) })
	t.Run("browser-target", func(t *testing.T) { testCatalogTargetSurvivesNewCursor(t, "browser", "playwright-chromium", false) })
	t.Run("tool-transport-error", func(t *testing.T) { testCatalogTargetSurvivesNewCursor(t, "tools", "go", true) })
	t.Run("browser-transport-error", func(t *testing.T) { testCatalogTargetSurvivesNewCursor(t, "browser", "playwright-chromium", true) })
	for _, exact := range []string{"8.0.4", ""} {
		name := exact
		if name == "" {
			name = "latest"
		}
		t.Run(name, func(t *testing.T) {
			s, ctx, uri := catalogIntegrationStore(t)
			now := time.Now().UTC().Truncate(time.Millisecond)
			key := tools.ServiceConfig{}.ComponentKey("services", "mongo")
			var mu sync.Mutex
			calls := []string{}
			tag := func(version string) map[string]any {
				return map[string]any{"name": version, "digest": "sha256:" + strings.Repeat("a", 64), "images": []map[string]string{{"os": "linux", "architecture": "amd64", "digest": "sha256:" + strings.Repeat("b", 64)}}}
			}
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				calls = append(calls, r.URL.Path)
				mu.Unlock()
				if strings.HasSuffix(r.URL.Path, "/99.0.0") {
					http.NotFound(w, r)
					return
				}
				if strings.HasSuffix(r.URL.Path, "/latest") {
					_ = json.NewEncoder(w).Encode(tag("latest"))
					return
				}
				if strings.HasSuffix(r.URL.Path, "/8.0.4") {
					_ = json.NewEncoder(w).Encode(tag("8.0.4"))
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"results": []any{tag("8.0.4")}, "next": nil})
			}))
			defer provider.Close()
			adapter := tools.ServiceImageResolver{Endpoint: provider.URL}
			run := func(at time.Time) tools.ComponentCatalog {
				t.Helper()
				claim := claimCatalog(t, s, ctx, key, "worker", at)
				chunk, err := adapter.DiscoverComponentChunk(ctx, claim, at)
				if err != nil {
					var pe *tools.ProviderError
					if !errors.As(err, &pe) {
						t.Fatal(err)
					}
					chunk.Failure = &pe.Failure
				}
				if applied, err := s.PublishComponentCatalogChunk(ctx, claim, chunk, at); err != nil || !applied {
					t.Fatalf("publish=%v,%v", applied, err)
				}
				return claim
			}
			missing := environment.Selector{Kind: environment.SelectExact, Version: "99.0.0"}
			requestCatalog(t, s, ctx, key, tools.CatalogRequest{Action: "ensure", Exact: missing.Version}, now)
			oldClaim := run(now)
			failed := readCatalog(t, s, ctx, key)
			if failed.Refresh.Phase != tools.CatalogFailed || failed.Refresh.Failure == nil || failed.Refresh.Failure.Retryable || failed.Refresh.NextAttemptAt != nil {
				t.Fatalf("missing Exact did not publish a terminal failure: %+v", failed.Refresh)
			}
			selector := environment.Selector{Kind: environment.SelectExact, Version: exact}
			if exact == "" {
				selector = environment.Selector{Kind: environment.SelectLatest}
			}
			if _, _, err := tools.ResolveComponentSelector(failed, selector, now); !errors.Is(err, tools.ErrCatalogPending) {
				t.Fatalf("another target inherited Exact failure: %v", err)
			}
			// Different goals are durable profile intents. Their concurrent ensures join
			// the one catalog operation; they cannot create competing catalog owners.
			var wg sync.WaitGroup
			accepted := make(chan tools.ComponentCatalog, 16)
			for range 16 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					c, err := s.RequestComponentCatalog(ctx, key, tools.CatalogRequest{Action: "ensure", Exact: exact}, now)
					if err != nil {
						t.Error(err)
						return
					}
					accepted <- c
				}()
			}
			wg.Wait()
			close(accepted)
			for c := range accepted {
				if c.Refresh.Generation != failed.Refresh.Generation+1 || c.Refresh.Continuation.Exact != exact {
					t.Fatalf("competing target operation: %+v", c.Refresh)
				}
			}
			if applied, err := s.FailComponentCatalog(ctx, oldClaim, tools.CatalogFailure{Code: "late_old_result"}, now); err != nil || applied {
				t.Fatalf("late target A result applied=%v,%v", applied, err)
			}
			stillFailed := requestCatalog(t, s, ctx, key, tools.CatalogRequest{Action: "ensure", Exact: missing.Version}, now)
			active := readCatalog(t, s, ctx, key)
			if stillFailed.Refresh.Generation != failed.Refresh.Generation || active.Refresh.Phase != tools.CatalogQueued || active.Refresh.Continuation.Exact != exact {
				t.Fatal("concurrent profile A replaced B's active work or reset its own failure")
			}
			// The stale Retry of A must not resume A's cursor in the accepted B operation.
			requestCatalog(t, s, ctx, key, tools.CatalogRequest{Action: "retry", Exact: exact, ExpectedGeneration: failed.Refresh.Generation}, now)
			run(now)
			resolved := readCatalog(t, s, ctx, key)
			if _, _, err := tools.ResolveComponentSelector(resolved, selector, now); err != nil {
				t.Fatalf("corrected selector unresolved: %v", err)
			}
			if err := s.Close(ctx); err != nil {
				t.Fatal(err)
			}
			restarted, err := Open(ctx, uri)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = restarted.Close(context.Background()) })
			for range 20 {
				outcome := requestCatalog(t, restarted, ctx, key, tools.CatalogRequest{Action: "ensure", Exact: missing.Version}, now.Add(time.Hour))
				a, b := outcome.Refresh, failed.Refresh
				if a.Generation != b.Generation || a.Failures != b.Failures || !a.Deadline.Equal(b.Deadline) || a.Phase != tools.CatalogFailed || a.NextAttemptAt != nil || b.NextAttemptAt != nil {
					t.Fatalf("retarget/restart reset A budget: %+v", a)
				}
			}
			// A terminal failure has no automatic retry deadline. Explicit Retry
			// still requires the expected generation and recovers lost acknowledgements.
			wrong := requestCatalog(t, restarted, ctx, key, tools.CatalogRequest{Action: "retry", Exact: missing.Version, ExpectedGeneration: failed.Refresh.Generation + 100}, now)
			if wrong.Refresh.Generation != failed.Refresh.Generation {
				t.Fatal("wrong generation accepted")
			}
			admin := restarted.client.Database("admin")
			if err := admin.RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: bson.M{"times": 1}}, {Key: "data", Value: bson.M{"failCommands": bson.A{"update"}, "writeConcernError": bson.M{"code": 64, "errmsg": "lost target retry acknowledgement"}}}}).Err(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				_ = admin.RunCommand(context.Background(), bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}).Err()
			}()
			retry := tools.CatalogRequest{Action: "retry", Exact: missing.Version, ExpectedGeneration: failed.Refresh.Generation}
			if failed.Refresh.RetryAt() == nil {
				t.Fatal("target failure lost explicit Retry cooldown")
			}
			retryAt := *failed.Refresh.RetryAt()
			first := requestCatalog(t, restarted, ctx, key, retry, retryAt)
			second := requestCatalog(t, restarted, ctx, key, retry, retryAt)
			if first.Refresh.Generation != resolved.Refresh.Generation+1 || second.Refresh.Generation != first.Refresh.Generation || first.Refresh.Continuation.Exact != missing.Version {
				t.Fatalf("lost response created/reset another target: %+v/%+v", first.Refresh, second.Refresh)
			}
			mu.Lock()
			defer mu.Unlock()
			for _, path := range calls[1:] {
				if strings.HasSuffix(path, "/99.0.0") {
					t.Fatalf("corrected goal queried old target: %v", calls)
				}
			}
			t.Logf("catalog-target-isolation: PASS; missing Exact -> %s; 16 concurrent profile ensures joined one generation; late old result rejected; 20 ensures after restart preserved terminal failure; expected-generation/lost-ack Retry fenced; HTTP paths=%v", name, calls)
		})
	}
}

// Tool/npm snapshots replace their traversal continuation. Verify that even a
// missing or incorrect adapter target cannot rewrite the accepted lookup goal.
func testCatalogTargetSurvivesNewCursor(t *testing.T, kind, id string, transport bool) {
	t.Helper()
	s, ctx, uri := catalogIntegrationStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	key := tools.ServiceConfig{}.ComponentKey(kind, id)
	requestCatalog(t, s, ctx, key, tools.CatalogRequest{Action: "ensure", Exact: "99.0.0"}, now)
	claim := claimCatalog(t, s, ctx, key, "worker", now)
	chunk := tools.CatalogChunk{Releases: []tools.ComponentRelease{{Version: "1.0.0"}},
		Continuation: tools.CatalogContinuation{Page: 1, ScanComplete: true, Visited: []string{}, Releases: []tools.ComponentRelease{{Version: "1.0.0"}}},
		Failure:      &tools.CatalogFailure{Code: "invalid_metadata", Message: "Selected exact version was not found."},
	}
	if kind == "browser" && !transport {
		provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{"dist-tags": map[string]string{"latest": "1.0.0"}, "versions": map[string]any{"1.0.0": map[string]any{"dist": map[string]string{"integrity": "sha512-fixture", "tarball": "https://fixture.invalid/playwright.tgz"}}}})
		}))
		defer provider.Close()
		adapter := tools.PlaywrightBrowserAdapter{}
		var err error
		chunk, err = adapter.DiscoverComponentChunk(ctx, claim, now)
		if err != nil {
			t.Fatal(err)
		}
		chunk.Complete = false
		chunk.Failure = &tools.CatalogFailure{Code: "invalid_metadata", Message: "Selected exact version was not found."}
	}
	if transport {
		chunk = tools.CatalogChunk{Failure: &tools.CatalogFailure{Code: "upstream_transport", Retryable: true, Message: "Provider could not be reached."}}
	}
	if chunk.Continuation.Exact != "" {
		t.Fatal("fixture must exercise a new targetless adapter cursor")
	}
	if ok, err := s.PublishComponentCatalogChunk(ctx, claim, chunk, now); err != nil || !ok {
		t.Fatalf("publish=%v,%v", ok, err)
	}
	failed := readCatalog(t, s, ctx, key)
	if transport {
		for attempt := 1; attempt < 3; attempt++ {
			if failed.Refresh.Continuation.Exact != "99.0.0" || failed.Refresh.Phase != tools.CatalogRetryWait {
				t.Fatalf("transport rewrote target/budget: %+v", failed.Refresh)
			}
			at := failed.Refresh.NextAttemptAt.Add(time.Millisecond)
			claim = claimCatalog(t, s, ctx, key, "worker", at)
			if ok, err := s.PublishComponentCatalogChunk(ctx, claim, chunk, at); err != nil || !ok {
				t.Fatalf("transport publish=%v,%v", ok, err)
			}
			failed = readCatalog(t, s, ctx, key)
		}
		if failed.Refresh.Failures != 3 {
			t.Fatal("transport budget not exhausted")
		}
	}
	if failed.Refresh.Continuation.Exact != "99.0.0" || failed.Refresh.Phase != tools.CatalogFailed {
		t.Fatalf("adapter rewrote target: %+v", failed.Refresh)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	restarted, err := Open(ctx, uri)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restarted.Close(context.Background()) })
	for range 20 {
		result := requestCatalog(t, restarted, ctx, key, tools.CatalogRequest{Action: "ensure", Exact: "99.0.0"}, now.Add(time.Hour))
		if result.Refresh.Generation != failed.Refresh.Generation || result.Refresh.Failures != failed.Refresh.Failures || !result.Refresh.Deadline.Equal(failed.Refresh.Deadline) {
			t.Fatalf("missing Exact automatically restarted: %+v", result.Refresh)
		}
	}
	// A general catalog discovery has a different target and can still proceed.
	general := requestCatalog(t, restarted, ctx, key, tools.CatalogRequest{Action: "ensure"}, now)
	if !failed.Fresh(now) && (general.Refresh.Continuation.Exact != "" || general.Refresh.Generation != failed.Refresh.Generation+1) {
		t.Fatalf("general discovery poisoned: %+v", general.Refresh)
	}
	if general.ForLookup("").Refresh.Phase == tools.CatalogFailed {
		t.Fatal("general lookup inherited exact failure")
	}
	t.Logf("catalog-target-immutable: PASS; %s target retained through new adapter cursor; 20 ensures after restart did not reset budget; general discovery remains available", kind)
}
