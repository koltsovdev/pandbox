package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/observability"
)

// scriptedCapabilityRetryRepository claims the same retry on every pass and
// answers each DeferArtifactCapabilityRetry call from deferErrors in order.
type scriptedCapabilityRetryRepository struct {
	capabilityRetryRepository
	deferErrors []error
	defers      int
}

func (r *scriptedCapabilityRetryRepository) ClaimArtifactCapabilityRetry(context.Context, string, time.Duration) (Artifact, bool, error) {
	return r.artifact, true, nil
}

func (r *scriptedCapabilityRetryRepository) DeferArtifactCapabilityRetry(context.Context, string, string, int64, time.Duration, string) (bool, error) {
	err := r.deferErrors[r.defers]
	r.defers++
	return err == nil, err
}

type scriptedCapabilityProbe struct {
	capabilityRetryBuilder
	failures int
}

func (b *scriptedCapabilityProbe) ReprobeCapabilities(context.Context, Artifact) (string, error) {
	if b.failures > 0 {
		b.failures--
		return "", &ClassifiedError{Class: FailureConfiguration, Code: "artifact_image_missing", Stage: "local_image_verification", Message: "The prepared image is missing. Prepare the profile again."}
	}
	return b.evidence, nil
}

// capabilityProbeOutcomes runs one BuildOne per pass through the production
// logger and returns the capability outcomes it published, in order.
func capabilityProbeOutcomes(t *testing.T, worker *Worker, passes int) []string {
	t.Helper()
	var output bytes.Buffer
	logger, exporter, err := observability.NewLogging(observability.LoggingConfig{}, &output)
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	previous := slog.Default()
	slog.SetDefault(logger)
	defer slog.SetDefault(previous)
	for range passes {
		_ = worker.BuildOne(t.Context())
	}
	var outcomes []string
	for _, line := range strings.Split(strings.TrimSpace(output.String()), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatal(err)
		}
		if record["event"] == "tool_worker_operation" && strings.HasPrefix(record["operation"].(string), "capability") {
			outcomes = append(outcomes, record["operation"].(string)+"="+record["outcome"].(string))
		}
	}
	return outcomes
}

func TestSavedCapabilityRetryIsAFailureNotARecovery(t *testing.T) {
	persistFailed := errors.New("capability retry write failed")
	for _, test := range []struct {
		name        string
		deferErrors []error
		failures    int
		passes      int
		want        []string
	}{
		{"first saved retry", []error{nil}, 1, 1, []string{"capability_probe=failed"}},
		{"failed write then saved retry", []error{persistFailed, nil}, 2, 2, []string{"capability_probe=failed", "capability_probe=failed"}},
		{"genuine recovery after a saved retry", []error{nil}, 1, 2, []string{"capability_probe=failed", "capability_publication=recovered"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			a := Artifact{BuildKey: strings.Repeat("a", 64), Tool: "codex", Version: "0.157.0", Platform: "linux/amd64", BaseImage: "base", RecipeRevision: CurrentRecipeRevision, SourceIdentity: "npm:0.157.0", Integrity: "sha512-x", BuildInputDigest: "lock", Image: "sha256:" + strings.Repeat("b", 64), Status: ArtifactReady, CapabilityRetryClaimant: "worker", CapabilityRetryGeneration: 4}
			encoded, _ := json.Marshal(testArtifactEvidence(a))
			repository := &scriptedCapabilityRetryRepository{capabilityRetryRepository: capabilityRetryRepository{artifact: a}, deferErrors: test.deferErrors}
			builder := &scriptedCapabilityProbe{capabilityRetryBuilder: capabilityRetryBuilder{evidence: string(encoded)}, failures: test.failures}
			worker, err := NewWorker(repository, []ReleaseProvider{providerStub{}}, builder, WorkerConfig{Service: ServiceConfig{BaseImage: "sha256:base"}})
			if err != nil {
				t.Fatal(err)
			}
			worker.id = "worker"
			got := capabilityProbeOutcomes(t, worker, test.passes)
			if strings.Join(got, ",") != strings.Join(test.want, ",") {
				t.Fatalf("published capability outcomes %v, want %v", got, test.want)
			}
		})
	}
}
