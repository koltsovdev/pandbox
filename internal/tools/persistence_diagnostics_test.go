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
)

type persistenceDiagnosticRepo struct {
	capabilityRetryRepository
}

func (r *persistenceDiagnosticRepo) DeferArtifactCapabilityRetry(context.Context, string, string, int64, time.Duration, string) (bool, error) {
	return false, errors.New("PRIVATE_PERSISTENCE_CANARY")
}
func (r *persistenceDiagnosticRepo) CompleteArtifactCapabilityRetry(context.Context, string, string, int64, string, time.Duration) (bool, error) {
	return false, errors.New("PRIVATE_PUBLICATION_CANARY")
}

type persistenceDiagnosticBuilder struct {
	capabilityRetryBuilder
	fail bool
}

func (b *persistenceDiagnosticBuilder) ReprobeCapabilities(context.Context, Artifact) (string, error) {
	if b.fail {
		return "", errors.New("PRIVATE_PROBE_CANARY")
	}
	return b.evidence, nil
}

func TestCapabilityPersistenceDiagnosticsDistinguishJoinedAndPublicationFailures(t *testing.T) {
	for _, mode := range []string{"probe", "validation", "publication"} {
		t.Run(mode, func(t *testing.T) {
			a := Artifact{BuildKey: strings.Repeat("a", 64), Tool: "codex", Version: "0.157.0", Platform: "linux/amd64", BaseImage: "base", RecipeRevision: CurrentRecipeRevision, SourceIdentity: "npm:0.157.0", Integrity: "sha512-x", BuildInputDigest: "lock", Image: "sha256:" + strings.Repeat("b", 64), Status: ArtifactReady, CapabilityRetryClaimant: "worker", CapabilityRetryGeneration: 4}
			encoded, _ := json.Marshal(testArtifactEvidence(a))
			builder := &persistenceDiagnosticBuilder{capabilityRetryBuilder: capabilityRetryBuilder{evidence: string(encoded)}, fail: mode == "probe"}
			if mode == "validation" {
				builder.evidence = "{}"
			}
			repository := &persistenceDiagnosticRepo{capabilityRetryRepository: capabilityRetryRepository{artifact: a}}
			worker, err := NewWorker(repository, []ReleaseProvider{providerStub{}}, builder, WorkerConfig{Service: ServiceConfig{BaseImage: "sha256:base"}})
			if err != nil {
				t.Fatal(err)
			}
			worker.id = "worker"
			var logs bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
			defer slog.SetDefault(previous)
			if worker.BuildOne(t.Context()) == nil {
				t.Fatal("persistence failure lost")
			}
			raw := logs.String()
			if strings.Contains(raw, "CANARY") {
				t.Fatal("private error exported")
			}
			if mode == "publication" {
				if !strings.Contains(raw, `"failure_operation":"capability_publication"`) || strings.Contains(raw, `"failure_operation":"capability_probe"`) {
					t.Fatal(raw)
				}
			} else if !strings.Contains(raw, `"failure_operation":"capability_probe"`) || !strings.Contains(raw, `"failure_operation":"capability_retry_persist"`) {
				t.Fatal(raw)
			}
		})
	}
}

type dependencyPersistenceDiagnosticRepo struct {
	dependencyBudgetRepository
	err error
}

func (r *dependencyPersistenceDiagnosticRepo) DeferArtifactDependency(context.Context, Artifact, Failure, time.Time) (bool, error) {
	return false, r.err
}

func TestDependencyPersistenceFailureRetainsBothOperations(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "write failed", err: errors.New("PRIVATE_PERSISTENCE_CANARY")},
		{name: "claim lost"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repository := &dependencyPersistenceDiagnosticRepo{
				dependencyBudgetRepository: dependencyBudgetRepository{artifact: Artifact{
					BuildKey: strings.Repeat("a", 64), CycleDeadline: time.Now().Add(time.Minute), Status: ArtifactBuilding, Generation: 1,
				}},
				err: tc.err,
			}
			builder := preflightBuilder{err: &ClassifiedError{Class: FailureConfiguration, Code: "buildx_state_read_only", Stage: "builder_preflight", Message: "Buildx state is read-only"}}
			worker, err := NewWorker(repository, []ReleaseProvider{providerStub{}}, builder, WorkerConfig{Service: ServiceConfig{BaseImage: "base"}})
			if err != nil {
				t.Fatal(err)
			}
			var output bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&output, nil)))
			defer slog.SetDefault(previous)
			if worker.BuildOne(t.Context()) == nil {
				t.Fatal("failure lost")
			}
			for _, operation := range []string{"dependency_check", "persist_dependency_retry"} {
				if !strings.Contains(output.String(), `"failure_operation":"`+operation+`"`) {
					t.Fatal(output.String())
				}
			}
			if tc.err == nil && !strings.Contains(output.String(), "artifact_dependency_claim_lost") {
				t.Fatal(output.String())
			}
			if strings.Contains(output.String(), "CANARY") {
				t.Fatal("private error escaped")
			}
		})
	}
}
