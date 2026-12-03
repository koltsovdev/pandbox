//go:build integration

package mongodb

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/koltsovdev/pandbox/internal/tools"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"testing"
	"time"
)

// Only the external glab distributions are fixtures. Mongo claims, bounded
// Worker.BuildOne admission, Buildx materialization, UID-1000 smoke verification
// and publication are production code. A fixture FIFO holds each verification
// container until a competing admission is denied while that container lives.
const preparationBenchmarkBarrier = "/tmp/pandbox-preparation-benchmark"

func TestPreparationDockerConcurrencyBenchmark(t *testing.T) {
	if os.Getenv("PANDBOX_TOOL_WORKER_CRASH_TESTS") != "1" {
		t.Skip("isolated Docker tools family required")
	}
	if os.Getenv("MONGO_TEST_URI") == "" || os.Getenv("PANDBOX_TEST_SANDBOX_IMAGE") == "" {
		t.Fatal("MongoDB and the owned sandbox image are required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	base, err := tools.ResolveLocalImage(ctx, "docker", os.Getenv("PANDBOX_TEST_SANDBOX_IMAGE"))
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("BUILDX_CONFIG", t.TempDir())
	archives := map[string][]byte{}
	for i := range 3 {
		version := fmt.Sprintf("1.116.%d", i)
		archives["/glab-"+version+".tar.gz"] = preparationBenchmarkArchive(t, version)
	}
	source := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		archive, ok := archives[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(archive)
	}))
	defer source.Close()
	service := tools.ServiceConfig{BaseImage: base, Platform: "linux/" + runtime.GOARCH, RecipeRevision: tools.CurrentRecipeRevision}
	artifacts := make([]tools.Artifact, 0, 3)
	for i := range 3 {
		version := fmt.Sprintf("1.116.%d", i)
		path := "/glab-" + version + ".tar.gz"
		release := tools.Release{Tool: "gitlab-cli", Version: version, SourceIdentity: "preparation-benchmark-" + version, SourceURL: source.URL + path, Integrity: fmt.Sprintf("%x", sha256.Sum256(archives[path]))}
		artifacts = append(artifacts, tools.Artifact{BuildKey: tools.BuildKey(release, service), Tool: release.Tool, Version: release.Version, SourceIdentity: release.SourceIdentity, SourceURL: release.SourceURL, Integrity: release.Integrity, BaseImage: base, Platform: service.Platform, RecipeRevision: service.RecipeRevision, Status: tools.ArtifactQueued, Priority: 100})
	}
	fixture := preparationBenchmarkFixture{t: t, parent: ctx, source: source, service: service, artifacts: artifacts}
	measured := fixture.run(3)
	if measured.MaxBuilds != 1 || measured.MaxSmokeContainers != 1 || !measured.QueueAtCapacityConfirmed || measured.AdmissionDenials == 0 {
		t.Fatalf("Docker preparation was not serialized under contention: %+v", measured)
	}
	data, _ := json.Marshal(measured)
	t.Logf("PANDBOX_PREPARATION_DOCKER_BENCHMARK phase=contended fixture_verification_barrier=admission_denied metrics=%s", data)
}

func preparationBenchmarkArchive(t *testing.T, version string) []byte {
	t.Helper()
	var output bytes.Buffer
	zip := gzip.NewWriter(&output)
	archive := tar.NewWriter(zip)
	// The Dockerfile also runs --version, as root. Only the real UID-1000
	// smoke container can rendezvous with the observer.
	program := []byte("#!/bin/sh\nset -eu\nif [ \"$(id -u)\" = 1000 ]; then\n" +
		"mkfifo " + preparationBenchmarkBarrier + "\nread -r result < " + preparationBenchmarkBarrier +
		"\ntest \"$result\" = release\nfi\nprintf 'glab " + version + "\\n'\n")
	if err := archive.WriteHeader(&tar.Header{Name: "bin/glab", Mode: 0755, Size: int64(len(program))}); err != nil {
		t.Fatal(err)
	}
	if _, err := archive.Write(program); err != nil {
		t.Fatal(err)
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	if err := zip.Close(); err != nil {
		t.Fatal(err)
	}
	return output.Bytes()
}
