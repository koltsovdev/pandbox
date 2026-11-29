//go:build integration

package mongodb

import (
	"context"
	"crypto/sha256"
	"fmt"
	"github.com/koltsovdev/pandbox/internal/tools"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

type preparationBenchmarkFixture struct {
	t         *testing.T
	parent    context.Context
	source    *httptest.Server
	service   tools.ServiceConfig
	artifacts []tools.Artifact
}

type preparationBenchmarkRun struct {
	fixture    *preparationBenchmarkFixture
	repository *preparationBenchmarkStore
	builder    *preparationBenchmarkBuilder
	worker     *tools.Worker
	observer   *preparationDockerObserver
	owner      string
	drivers    int
	started    time.Time
}

func (f preparationBenchmarkFixture) open(ctx context.Context) (*preparationBenchmarkStore, string) {
	uri, database := isolatedIntegrationURI(f.t, os.Getenv("MONGO_TEST_URI"))
	store, err := Open(ctx, uri)
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { _ = store.Close(context.Background()); dropIntegrationDatabase(f.t, uri, database) })
	owner := fmt.Sprintf("preparation-benchmark-%x", sha256.Sum256([]byte(database)))
	f.t.Cleanup(func() { cleanupPreparationBenchmarkDocker(f.t, owner) })
	return &preparationBenchmarkStore{Store: store, claims: map[string]time.Time{}}, owner
}

func (f preparationBenchmarkFixture) prepare(ctx context.Context, drivers int) *preparationBenchmarkRun {
	repository, owner := f.open(ctx)
	run := &preparationBenchmarkRun{fixture: &f, repository: repository, owner: owner, drivers: drivers, observer: &preparationDockerObserver{scope: "owned_smoke_containers_only"}}
	seedLegacyPreparationLimit(f.t, ctx, repository.Store, 5, 9)
	run.builder = &preparationBenchmarkBuilder{repository: repository.Store, BuildxBuilder: tools.BuildxBuilder{OwnerScope: owner, SourceClient: f.source.Client(), ImageLabels: ciToolImageLabels()}}
	worker, err := tools.NewWorker(repository, []tools.ReleaseProvider{toolWorkerProvider{}}, run.builder, tools.WorkerConfig{Service: f.service, BuildTimeout: 70 * time.Second, Lease: 80 * time.Second})
	if err != nil {
		f.t.Fatal(err)
	}
	run.worker = worker
	return run
}

func (f preparationBenchmarkFixture) run(drivers int) preparationBenchmarkResult {
	f.t.Helper()
	ctx, cancel := context.WithCancel(f.parent)
	defer cancel()
	run := f.prepare(ctx, drivers)
	run.started = time.Now()
	run.enqueue(ctx)
	elapsed := run.execute(ctx, cancel)
	return run.result(elapsed)
}
