package tools

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/environment"
)

func TestProfilePreparationFrontendContract(t *testing.T) {
	now := time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC)
	resolution := environment.Resolution{Platform: DefaultPlatform, BaseImage: "base", BuildInputDigest: "inputs", Tools: []environment.Tool{{ID: "codex", Version: "0.155.0"}}, Services: []environment.Service{{ID: "mongo", Version: "8.0.4", Image: "docker.io/library/mongo@sha256:" + strings.Repeat("a", 64), PlatformDigest: "sha256:" + strings.Repeat("b", 64), MongoMode: "standalone"}}}
	resolution.WorkspaceBuildKey, resolution.EnvironmentFingerprint, _ = resolution.Identity()
	profile := environment.Profile{ID: "chat-wars", Name: "Chat Wars", Revision: 1, Status: "preparing", Definition: environment.Definition{Tools: []environment.ToolChoice{{ID: "codex", Selector: environment.Selector{Kind: environment.SelectExact, Version: "0.155.0"}}}, Services: []environment.ServiceChoice{{ID: "mongo", Selector: environment.Selector{Kind: environment.SelectExact, Version: "8.0.4"}, MongoMode: "standalone"}}}, Desired: &resolution}
	if err := profile.Definition.Validate(); err != nil {
		t.Fatal(err)
	}
	lease := now.Add(time.Minute)
	artifact := Artifact{Kind: ArtifactWorkspaceEnvironment, Environment: &resolution, BuildKey: resolution.WorkspaceBuildKey, Platform: resolution.Platform, BuildInputDigest: resolution.BuildInputDigest, Generation: 3, Status: ArtifactBuilding, LeaseExpiresAt: &lease, ExecutionAttempts: 1, Progress: &ArtifactProgress{Stage: "materializing", Revision: 7, StageStartedAt: now}}
	worker := WorkerState{HeartbeatAt: now}
	building := ProjectProfilePreparation(profile, &artifact, nil, worker, now)
	artifact.Status = ArtifactReady
	profile.Work = &environment.PreparationWork{Stage: "service_images", Target: resolution.EnvironmentFingerprint, Phase: "running", Fence: 2, Attempts: 1, LeaseUntil: lease, Deadline: lease, StageStartedAt: now, UpdatedAt: now}
	services := ProjectProfilePreparation(profile, &artifact, nil, worker, now.Add(time.Second))
	readyResolution := resolution
	readyResolution.WorkspaceImage = "sha256:" + strings.Repeat("c", 64)
	readyResolution.LocalImage = localTestImage(readyResolution.WorkspaceImage)
	profile.Ready, profile.Status = &readyResolution, "ready"
	ready := ProjectProfilePreparation(profile, &artifact, nil, worker, now.Add(3*time.Second))
	profile.Ready, profile.Status = nil, "preparing"
	failedWork := *profile.Work
	profile.Work = &failedWork
	profile.Work.Phase = "failed"
	profile.Work.ReasonCode = "service_image_unavailable"
	profile.Work.Reason = "The service image is unavailable."
	profile.Work.UpdatedAt = now.Add(-time.Minute)
	failed := ProjectProfilePreparation(profile, &artifact, nil, worker, now.Add(2*time.Second))
	fallback := projectFailedCandidateOnPreviousRelease(profile, resolution, artifact, worker, now)
	if !ready.ReadyForCreate(now) {
		t.Fatal("fixture is not actually ready")
	}
	if !fallback.ReadyForCreate(now) || fallback.Preparation.State != "failed" || fallback.Preparation.NextAttemptAt == nil {
		t.Fatalf("failed candidate revoked the previous release: %+v %+v", fallback.Admission, fallback.Preparation)
	}
	data, err := json.MarshalIndent(map[string]environment.Profile{"building": building, "services": services, "failed": failed, "ready": ready, "fallback": fallback}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	// Frontend fixtures use synthetic build identities. Keep the equality
	// between each profile, its artifact, and its published release.
	buildKeys := strings.NewReplacer(
		resolution.WorkspaceBuildKey, strings.Repeat("1", 64),
		fallback.Ready.WorkspaceBuildKey, strings.Repeat("2", 64),
	)
	fixture := buildKeys.Replace(string(data))
	path := "../../testdata/preparation-projector.json"
	if os.Getenv("UPDATE_PROJECTOR_FIXTURE") == "1" {
		if err := os.WriteFile(path, []byte(fixture+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	expected, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(expected)) != fixture {
		t.Fatal("frontend fixture differs from production projector; regenerate with UPDATE_PROJECTOR_FIXTURE=1")
	}
	t.Logf("production counters: materializing=%d/%d service_images=%d/%d ready=%d/%d", building.Preparation.ArtifactGeneration, building.Preparation.ProgressRevision, services.Preparation.ArtifactGeneration, services.Preparation.ProgressRevision, ready.Preparation.ArtifactGeneration, ready.Preparation.ProgressRevision)
}

// projectFailedCandidateOnPreviousRelease models the 2026-11-03 incident: the
// candidate failed verification while an older verified release still exists.
func projectFailedCandidateOnPreviousRelease(profile environment.Profile, candidate environment.Resolution, artifact Artifact, worker WorkerState, now time.Time) environment.Profile {
	previous := candidate
	previous.Tools = []environment.Tool{{ID: "codex", Version: "0.154.0"}}
	previous.WorkspaceBuildKey, previous.EnvironmentFingerprint, _ = previous.Identity()
	previous.WorkspaceImage = "sha256:" + strings.Repeat("d", 64)
	previous.LocalImage = localTestImage(previous.WorkspaceImage)
	reason := "Claude 2.1.316: Claude artifact behavior could not be verified: resume changed identity"
	profile.Ready, profile.Work, profile.Status, profile.Failure = &previous, nil, "failed", reason
	profile.PublishedDefinition = profile.Definition.PublicationDefinition()
	artifact.Status, artifact.Stage, artifact.Failure, artifact.UpdatedAt = ArtifactFailed, "failed", reason, now.Add(-10*time.Minute)
	artifact.LastFailure = &Failure{Class: FailureCompatibility, Code: "workspace_claude_behavior_mismatch", Stage: "workspace_verification", Message: reason}
	artifact.Progress = &ArtifactProgress{Stage: "failed", Revision: 9, StageStartedAt: artifact.UpdatedAt, LastProgressAt: artifact.UpdatedAt}
	return ProjectProfilePreparation(profile, &artifact, nil, worker, now)
}
