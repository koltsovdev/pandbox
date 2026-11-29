//go:build toolintegration

package tools

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/testutil/preparationmeasurement"
)

// Only the external distribution is a tiny fixture. Claim, build dispatch,
// immutable materialization, UID 1000 verification and publication are real.
func TestWorkerBuildsPinnedTinyDependency(t *testing.T) {
	base := os.Getenv("PANDBOX_TEST_SANDBOX_IMAGE")
	if base == "" {
		t.Skip("owned Docker fixture required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	base, err := ResolveLocalImage(ctx, "docker", base)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("BUILDX_CONFIG", t.TempDir())
	var archive bytes.Buffer
	gzipWriter := gzip.NewWriter(&archive)
	writer := tar.NewWriter(gzipWriter)
	program := []byte("#!/bin/sh\nprintf 'glab 1.116.0\\n'\n")
	if err := writer.WriteHeader(&tar.Header{Name: "bin/glab", Mode: 0755, Size: int64(len(program))}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(program); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gzipWriter.Close(); err != nil {
		t.Fatal(err)
	}
	var downloads atomic.Int32
	source := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/glab.tar.gz" {
			http.NotFound(w, r)
			return
		}
		downloads.Add(1)
		_, _ = w.Write(archive.Bytes())
	}))
	defer source.Close()
	release := Release{Tool: "gitlab-cli", Version: "1.116.0", SourceIdentity: "owned-tiny-glab", SourceURL: source.URL + "/glab.tar.gz", Integrity: sha256Hex(archive.Bytes())}
	service := ServiceConfig{BaseImage: base, Platform: "linux/" + runtime.GOARCH, RecipeRevision: CurrentRecipeRevision}
	artifact := Artifact{BuildKey: BuildKey(release, service), Tool: release.Tool, Version: release.Version, SourceIdentity: release.SourceIdentity, SourceURL: release.SourceURL, Integrity: release.Integrity, Platform: service.Platform, BaseImage: base, RecipeRevision: CurrentRecipeRevision}
	repo := &tinyDependencyRepository{coldBuildRepository: coldBuildRepository{artifact: artifact}}
	labels := map[string]string{}
	if raw := os.Getenv("PANDBOX_RESOURCE_LABELS"); raw != "" {
		if err := json.Unmarshal([]byte(raw), &labels); err != nil {
			t.Fatal(err)
		}
	}
	measurement := preparationmeasurement.NewSingleCPUFixture(t)
	builder := BuildxBuilder{DockerBinary: measurement.Docker, OwnerScope: "tiny-dependency-" + os.Getenv("CI_JOB_ID"), SourceClient: source.Client(), ImageLabels: labels}
	t.Cleanup(func() {
		if repo.attempt == nil {
			return
		}
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if out, err := exec.CommandContext(cleanup, "docker", "image", "rm", repo.attempt.Locator).CombinedOutput(); err != nil {
			t.Errorf("owned dependency output cleanup: %v %s", err, out)
		}
	})
	worker, err := NewWorker(repo, []ReleaseProvider{providerStub{}}, builder, WorkerConfig{BuildTimeout: 80 * time.Second, Lease: 90 * time.Second, Service: service})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.BuildOne(ctx); err != nil {
		t.Fatal(err)
	}
	if repo.completed.Status != ArtifactReady || repo.completed.Image == "" || downloads.Load() != 1 || repo.attempt == nil || repo.attempt.Candidate == nil {
		t.Fatalf("incomplete real worker flow: %+v downloads=%d", repo.completed, downloads.Load())
	}
	measurement.AssertWorker(t, "ordinary")
	proof, err := ParseArtifactEvidence(repo.completed.Evidence)
	if err != nil || proof.LocalImage.Validate() != nil {
		t.Fatalf("invalid immutable proof: %+v %v", proof, err)
	}
	if err := worker.BuildOne(ctx); err != nil {
		t.Fatal(err)
	}
	if downloads.Load() != 1 {
		t.Fatal("completed work downloaded its distribution again")
	}
	bad := artifact
	bad.Integrity = strings.Repeat("0", 64)
	if _, _, err := builder.Build(ctx, bad); err == nil {
		t.Fatal("changed archive integrity was accepted")
	}
	containers, err := exec.CommandContext(ctx, "docker", "ps", "-aq", "--filter", "label=io.pandbox.tool-owner="+builder.OwnerScope).Output()
	if err != nil || strings.TrimSpace(string(containers)) != "" {
		t.Fatalf("worker smoke cleanup incomplete: %s %v", containers, err)
	}
}

type tinyDependencyRepository struct {
	coldBuildRepository
	attempt *MaterializationAttempt
	claimed bool
}

func (r *tinyDependencyRepository) ClaimArtifact(_ context.Context, owner string, _ time.Duration) (Artifact, bool, error) {
	if r.claimed {
		return Artifact{}, false, nil
	}
	r.claimed = true
	r.artifact.Claimant = owner
	r.artifact.Generation = 1
	r.artifact.Status = ArtifactBuilding
	return r.artifact, true, nil
}
func (r *tinyDependencyRepository) SaveArtifactMaterialization(_ context.Context, a Artifact, attempt *MaterializationAttempt) (bool, error) {
	if a.BuildKey != r.artifact.BuildKey || a.Claimant != r.artifact.Claimant || a.Generation != r.artifact.Generation {
		return false, errors.New("materialization fence mismatch")
	}
	copy := *attempt
	r.attempt = &copy
	return true, nil
}
func (r *tinyDependencyRepository) CompleteArtifact(ctx context.Context, key, owner string, generation int64, image, evidence string) (bool, error) {
	if key != r.artifact.BuildKey || owner != r.artifact.Claimant || generation != r.artifact.Generation {
		return false, errors.New("publication fence mismatch")
	}
	return r.coldBuildRepository.CompleteArtifact(ctx, key, owner, generation, image, evidence)
}
