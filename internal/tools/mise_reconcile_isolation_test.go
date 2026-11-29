package tools

import (
	"context"
	"testing"
	"time"
)

type reviewerDemandReconcile struct {
	workerRepositoryStub
	WorkerControlRepository
	pending []string
	targets []string
}

func (r *reviewerDemandReconcile) WorkerState(context.Context) (WorkerState, error) {
	return WorkerState{RequestedRevision: 2, CompletedRevision: 1, Status: "ready"}, nil
}
func (r *reviewerDemandReconcile) CatalogState(_ context.Context, id string, _ ServiceConfig) (CatalogState, error) {
	return CatalogState{Tool: id, LatestVersion: "1.0.0", Revision: 1, CheckedAt: time.Now(), ValidUntil: time.Now().Add(time.Hour)}, nil
}
func (r *reviewerDemandReconcile) Release(_ context.Context, id, version string) (Release, error) {
	return Release{Tool: id, Version: version, SourceIdentity: id + ":" + version, SourceURL: "https://example.invalid/release", Integrity: "integrity"}, nil
}
func (r *reviewerDemandReconcile) SetReconcileTargets(_ context.Context, _ string, _ int64, targets []string, _ time.Time) error {
	r.targets = append([]string{}, targets...)
	return nil
}

type reviewerNamedProvider string

func (p reviewerNamedProvider) Tool() string { return string(p) }
func (p reviewerNamedProvider) Discover(context.Context) ([]Release, string, error) {
	return nil, "", nil
}

func TestReviewerOptionalVersionDiscoveryCannotBlockCoreReconcile(t *testing.T) {
	for _, pending := range []bool{false, true} {
		name := "no_optional_demand"
		if pending {
			name = "unavailable_optional_tool"
		}
		t.Run(name, func(t *testing.T) {
			repo := &reviewerDemandReconcile{}
			if pending {
				repo.pending = []string{"an-optional-tool"}
			}
			w := &Worker{repository: repo, providers: []ReleaseProvider{reviewerNamedProvider("codex"), reviewerNamedProvider("gitlab-cli")}, config: WorkerConfig{Service: ServiceConfig{Platform: "linux/amd64", BaseImage: "sha256:base", RecipeRevision: CurrentRecipeRevision}}, now: time.Now}
			for range 3 {
				if err := w.completeRequestedReconcile(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			if len(repo.targets) != 2 {
				t.Fatalf("Codex/glab discovery is ready but core reconcile cannot publish its targets while optional version demand remains: targets=%v pending=%v", repo.targets, repo.pending)
			}
		})
	}
}
