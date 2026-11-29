//go:build integration

package mongodb

import (
	"context"
	"errors"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/tools"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type dependencyProbeBuilder struct {
	err        error
	probes     int
	executions int
}

func (b *dependencyProbeBuilder) CheckMaterializer(context.Context, string, bool) (string, error) {
	b.probes++
	return "", b.err
}

func (b *dependencyProbeBuilder) Build(context.Context, tools.Artifact) (string, string, error) {
	b.executions++
	return "", "", errors.New("dependency did not block the build")
}

func TestPreparationDependencyRetryPolicy(t *testing.T) {
	for _, tc := range []struct {
		name, code string
		cause      error
		stop       bool
	}{
		{
			name: "worker files keep automatic backoff", code: "builder_local_space_full",
			cause: &os.PathError{Op: "mkdir", Path: "private-test-directory", Err: syscall.ENOSPC},
		},
		{
			name: "confirmed Docker storage stops", code: "artifact_storage_full", stop: true,
			cause: &tools.ClassifiedError{Class: tools.FailureConfiguration, Code: "artifact_storage_full"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, ctx, _ := catalogIntegrationStore(t)
			builder := &dependencyProbeBuilder{err: tc.cause}
			worker, err := tools.NewWorker(store, []tools.ReleaseProvider{toolWorkerProvider{}}, builder,
				tools.WorkerConfig{Service: tools.ServiceConfig{BaseImage: "base", Platform: tools.DefaultPlatform}})
			if err != nil {
				t.Fatal(err)
			}
			queue := func(key string) {
				t.Helper()
				artifact := tools.Artifact{BuildKey: key, Tool: "gitlab-cli", Version: "1.0.0", SourceIdentity: "fixture",
					SourceURL: "https://example.invalid/tool.tar.gz", Integrity: strings.Repeat("d", 64),
					Platform: tools.DefaultPlatform, BaseImage: "base", RecipeRevision: tools.CurrentRecipeRevision,
					Status: tools.ArtifactQueued}
				if _, _, err := store.EnsureArtifact(ctx, artifact, 2); err != nil {
					t.Fatal(err)
				}
			}
			first := strings.Repeat("a", 64)
			queue(first)
			build := func(key string) tools.Artifact {
				t.Helper()
				if err := worker.BuildOne(ctx); err == nil {
					t.Fatal("the dependency failure was hidden")
				}
				artifact, err := store.Artifact(ctx, key)
				if err != nil || artifact.LastFailure == nil || artifact.LastFailure.Code != tc.code ||
					artifact.ExecutionAttempts != 0 || strings.Contains(artifact.LastFailure.Message, "private-test-directory") {
					t.Fatalf("incorrect stored dependency result: %+v (%v)", artifact, err)
				}
				return artifact
			}
			if tc.stop {
				for _, key := range []string{first, strings.Repeat("b", 64)} {
					if key != first {
						queue(key)
					}
					a := build(key)
					if a.Status != tools.ArtifactFailed || a.LastFailure.Class != tools.FailureConfiguration || a.NextAttemptAt != nil {
						t.Fatalf("Docker storage failure did not stop preparation: %+v", a)
					}
				}
			} else {
				for index, delay := range []time.Duration{2, 4, 8, 16, 30, 30} {
					if index != 0 {
						// Advance eligibility without changing the worker's
						// real observation cache or waiting out the backoff.
						_, err := store.database.Collection(ToolArtifactsCollection).UpdateByID(ctx, first,
							bson.M{"$set": bson.M{"next_attempt_at": time.Unix(0, 0)}})
						if err != nil {
							t.Fatal(err)
						}
					}
					a := build(first)
					if a.Status != tools.ArtifactQueued || a.LastFailure.Class != tools.FailureInfrastructure ||
						a.NextAttemptAt == nil || a.NextAttemptAt.Sub(a.LastFailure.OccurredAt) != delay*time.Second ||
						a.DependencyChecks != int64(index+1) {
						t.Fatalf("automatic backoff at check %d did not schedule %ds: %+v", index+1, delay, a)
					}
				}
			}
			if builder.probes != 1 || builder.executions != 0 {
				t.Fatalf("fresh and cached failures did not share one probe: %+v", builder)
			}
			var state bson.Raw
			if err := store.database.Collection(ToolWorkerStateCollection).FindOne(ctx, bson.M{"_id": tools.WorkerStateID}).Decode(&state); err != nil {
				t.Fatal(err)
			}
			materializer, err := state.LookupErr("materializer")
			if err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"probe_step", "probe_duration_ms"} {
				if _, err := materializer.Document().LookupErr(key); err == nil {
					t.Fatalf("log-only field %q was persisted", key)
				}
			}
		})
	}
}
