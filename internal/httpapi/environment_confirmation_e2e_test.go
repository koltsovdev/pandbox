//go:build e2e

package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/containerd/errdefs"
	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/environmentprobe"
	"github.com/koltsovdev/pandbox/internal/session"
	"github.com/koltsovdev/pandbox/internal/store/mongodb"
	"github.com/koltsovdev/pandbox/internal/tools"
	"github.com/moby/moby/client"
)

func runEnvironmentConfirmationNegative(t *testing.T, ctx context.Context, store *mongodb.Store, engine *client.Client, socket string, published environment.Profile) {
	t.Helper()
	original, err := store.Artifact(ctx, published.Ready.WorkspaceBuildKey)
	if err != nil {
		t.Fatal(err)
	}
	proof, err := tools.ParseArtifactEvidence(original.Evidence)
	if err != nil || proof.Workspace == nil || original.Attempt == nil {
		t.Fatalf("positive fixture lacks artifact proof: %v", err)
	}
	var input tools.MiseFrozenInput
	if err := json.Unmarshal(original.BuildInput, &input); err != nil || len(input.Config) == 0 || len(input.Lock) == 0 {
		t.Fatalf("positive fixture lacks valid frozen input: %v", err)
	}
	input.Config = append(input.Config, "\n# Fixture with the GitHub config directory removed.\n"...)
	buildInput, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	candidate := *published.Desired
	candidate.ObservedDesiredAt = &published.Desired.ResolvedAt
	candidate.ObservedDesiredFingerprint = published.Desired.EnvironmentFingerprint
	candidate.ObservedDesiredValidUntil = published.Desired.ValidUntil
	candidate.ResolvedAt = time.Now().UTC()
	candidate.BuildInputDigest = fmt.Sprintf("%x", sha256.Sum256(buildInput))
	candidate.WorkspaceBuildKey, candidate.EnvironmentFingerprint, err = candidate.Identity()
	if err != nil {
		t.Fatal(err)
	}

	originalRef := original.Attempt.Locator
	owner, err := store.InstallationID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	attemptID := fmt.Sprintf("%x", sha256.Sum256([]byte(original.Attempt.ID+"/missing-github-config-directory")))
	tag := "pandbox-artifact:" + attemptID
	directory := t.TempDir()
	dockerfile := "FROM " + originalRef + "\nUSER root\nRUN rmdir /home/sandbox/.config/gh\nUSER sandbox\n"
	if err = os.WriteFile(filepath.Join(directory, "Dockerfile"), []byte(dockerfile), 0600); err != nil {
		t.Fatal(err)
	}
	fixture := original
	fixture.BuildKey = candidate.WorkspaceBuildKey
	fixture.BuildInputDigest = candidate.BuildInputDigest
	fixture.BuildInput = buildInput
	fixture.Environment = &candidate
	fixture.Attempt = &tools.MaterializationAttempt{ID: attemptID, Locator: tag, EngineID: original.LocalImage.EngineID, Generation: original.Generation, Claimant: original.Claimant}
	builder := tools.BuildxBuilder{OwnerScope: owner, ImageLabels: ciResourceLabels(t)}
	local, err := builder.MaterializeLocalImage(ctx, tools.LocalMaterializationRecipe{
		Artifact: fixture, Directory: directory, Arguments: []string{"--platform", original.Platform}, Inputs: []string{originalRef},
	})
	if err != nil {
		t.Fatalf("build negative image: %v", err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if out, err := exec.CommandContext(cleanup, "docker", "image", "rm", tag).CombinedOutput(); err != nil {
			t.Errorf("negative image cleanup: %v %s", err, out)
		}
	})
	args := []string{"run", "--rm", "--network=none", "--user=1000:1000"}
	for key, value := range ciResourceLabels(t) {
		args = append(args, "--label", key+"="+value)
	}
	args = append(args, "--entrypoint=/bin/sh", tag, "-ceu", `. /opt/pandbox/runtime/process-profile.sh; test ! -d /home/sandbox/.config/gh; gh --version`)
	if out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil || !strings.Contains(string(out), "gh version") {
		t.Fatalf("negative image must retain a working gh binary: %v %s", err, out)
	}

	// Publish the build evidence for the derived fixture through the normal
	// artifact CAS. Removing the empty directory is invisible to that proof.
	if ok, err := store.SetEnvironmentDesiredCAS(ctx, published.ID, published.Revision, candidate, candidate.ResolvedAt); err != nil || !ok {
		t.Fatalf("set negative candidate: %t %v", ok, err)
	}
	a := tools.Artifact{Kind: tools.ArtifactWorkspaceEnvironment, Status: tools.ArtifactQueued, Platform: original.Platform, BaseImage: original.BaseImage,
		BuildKey: candidate.WorkspaceBuildKey, BuildInput: buildInput, BuildInputDigest: candidate.BuildInputDigest, Environment: &candidate, Priority: 10_000}
	if _, inserted, err := store.EnsureArtifact(ctx, a, 8); err != nil || !inserted {
		t.Fatalf("seed negative artifact: %t %v", inserted, err)
	}
	const claimant = "environment-negative-fixture"
	a, claimed, err := store.ClaimArtifact(ctx, claimant, time.Minute)
	if err != nil || !claimed || a.BuildKey != candidate.WorkspaceBuildKey {
		t.Fatalf("claim negative artifact: %q %t %v", a.BuildKey, claimed, err)
	}
	proof.Image, proof.LocalImage, proof.Workspace.Image = local.ImageID, local, local.ImageID
	proof.BuildKey, proof.BuildInputDigest, proof.EnvironmentFingerprint = a.BuildKey, a.BuildInputDigest, candidate.EnvironmentFingerprint
	encoded, err := json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := store.CompleteArtifact(ctx, a.BuildKey, claimant, a.Generation, local.ImageID, string(encoded)); err != nil || !ok {
		t.Fatalf("confirm negative build artifact: %t %v", ok, err)
	}
	req := environment.ProbeRequest{
		ProfileID: published.ID, OwnerID: published.OwnerID, Revision: published.Revision, Fingerprint: candidate.EnvironmentFingerprint,
		Artifact: artifact.Ref{BuildKey: a.BuildKey, Generation: a.Generation, LocalImage: local},
	}
	claim, ok, err := store.ClaimEnvironmentPreparation(ctx, published, environment.SandboxConfirmationWorkStage, req.Target(), claimant, time.Now().UTC())
	if err != nil || !ok {
		t.Fatalf("claim sandbox confirmation: %t %v", ok, err)
	}
	req.Claimant, req.Fence = claim.Claimant, claim.Fence
	probeCtx, stop := context.WithTimeout(ctx, 90*time.Second)
	defer stop()
	result, err := environmentprobe.Client(socket)(probeCtx, req)
	if err != nil || result.Published || result.SessionID == "" || result.Code != "sandbox_materialization_failed" {
		t.Fatalf("candidate was not rejected during real materialization: %+v %v", result, err)
	}
	finishConfirmationFixture(t, ctx, store, published, claim, result)
	observed, err := store.EnvironmentProfileForAdmission(ctx, published.OwnerID, published.ID)
	if err != nil || !observed.ReadyForCreate(time.Now()) || observed.Ready.ReleaseID() != published.Ready.ReleaseID() {
		t.Fatalf("negative candidate changed previous Ready: %+v %v", observed, err)
	}

	record := waitForEnvironmentProbeDeletion(t, ctx, store, result.SessionID)
	if _, err := engine.ContainerInspect(ctx, record.ContainerID, client.ContainerInspectOptions{}); !errdefs.IsNotFound(err) {
		t.Fatalf("deleted probe still has a workspace container: %v", err)
	}
	if _, err := engine.NetworkInspect(ctx, "pandbox-"+record.ID+"-services", client.NetworkInspectOptions{}); !errdefs.IsNotFound(err) {
		t.Fatalf("deleted probe still has a service network: %v", err)
	}
	for _, service := range candidate.Services {
		if _, err := engine.ContainerInspect(ctx, "pandbox-"+record.ID+"-"+service.ID, client.ContainerInspectOptions{}); !errdefs.IsNotFound(err) {
			t.Fatalf("deleted probe still has %s: %v", service.ID, err)
		}
	}
	t.Log("PANDBOX_ENV_CONFIRMATION_NEGATIVE_RECEIPT gh=working materialization=failed previous_release=ready probe=deleted")
}

func waitForEnvironmentProbeDeletion(t *testing.T, ctx context.Context, store *mongodb.Store, sessionID string) session.Record {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		record, err := store.SessionByID(ctx, sessionID)
		if err != nil {
			t.Fatal(err)
		}
		if record.Status == session.StateDeleted && !record.CleanupPending {
			return record
		}
		if time.Now().After(deadline) {
			t.Fatalf("probe deletion did not complete: status=%s cleanup_pending=%t", record.Status, record.CleanupPending)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func runEnvironmentConfirmationPIDDenial(t *testing.T, ctx context.Context, store *mongodb.Store, socket string, published environment.Profile, probes *measuredProbeSessions) {
	t.Helper()
	current, err := store.EnvironmentProfile(ctx, published.OwnerID, published.ID)
	if err != nil || current.Desired == nil {
		t.Fatalf("read current profile candidate: %v", err)
	}
	candidate := *published.Ready
	candidate.ObservedDesiredAt = &current.Desired.ResolvedAt
	candidate.ObservedDesiredFingerprint = current.Desired.EnvironmentFingerprint
	candidate.ObservedDesiredValidUntil = current.Desired.ValidUntil
	candidate.ResolvedAt = time.Now().UTC()
	candidate.PreparationOwner, candidate.PreparationFence, candidate.PreparationTarget = "", 0, ""
	// A service-only change reuses the verified browser/Codex image while
	// exercising promotion of a different release if confirmation succeeds.
	candidate.Services = nil
	key, fingerprint, err := candidate.Identity()
	if err != nil || key != published.Ready.WorkspaceBuildKey || fingerprint == published.Ready.EnvironmentFingerprint {
		t.Fatalf("fixture must reuse the workspace and change the release: key=%s fingerprint=%s error=%v", key, fingerprint, err)
	}
	candidate.EnvironmentFingerprint = fingerprint
	if ok, err := store.SetEnvironmentDesiredCAS(ctx, current.ID, current.Revision, candidate, candidate.ResolvedAt); err != nil || !ok {
		t.Fatalf("set PID denial candidate: %t %v", ok, err)
	}
	req := environment.ProbeRequest{
		ProfileID: current.ID, OwnerID: current.OwnerID, Revision: current.Revision, Fingerprint: fingerprint,
		Artifact: artifact.Ref{BuildKey: key, Generation: candidate.ArtifactGeneration, LocalImage: candidate.LocalImage},
	}
	claim, ok, err := store.ClaimEnvironmentPreparation(ctx, current, environment.SandboxConfirmationWorkStage, req.Target(), "environment-pid-denial", time.Now().UTC())
	if err != nil || !ok {
		t.Fatalf("claim PID denial candidate: %t %v", ok, err)
	}
	req.Claimant, req.Fence = claim.Claimant, claim.Fence
	probes.deny.Store(true)
	probeCtx, stop := context.WithTimeout(ctx, 45*time.Second)
	defer stop()
	result, err := environmentprobe.Client(socket)(probeCtx, req)
	if err != nil || result.Published || result.Stale || result.SessionID == "" ||
		result.Code != "preparation_pid_limit" || result.Retryable ||
		result.Reason != "Environment verification reached its process and thread limit." {
		t.Fatalf("PID denial was not rejected during confirmation: %+v %v", result, err)
	}
	select {
	case err := <-probes.denials:
		if err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatal("confirmation returned before recording an actual PID denial")
	}
	finishConfirmationFixture(t, ctx, store, current, claim, result)
	observed, err := store.EnvironmentProfileForAdmission(ctx, current.OwnerID, current.ID)
	if err != nil || !observed.ReadyForCreate(time.Now()) || observed.Ready.ReleaseID() != published.Ready.ReleaseID() ||
		observed.Work == nil || !observed.Work.IsSandboxConfirmation() || observed.Work.ReasonCode != result.Code || observed.Work.Reason != result.Reason {
		t.Fatalf("PID denial did not preserve Ready and record the stage and reason: %+v %v", observed, err)
	}
	// The next scenario saves owner limits after this probe finishes deleting.
	waitForEnvironmentProbeDeletion(t, ctx, store, result.SessionID)
	t.Logf("PANDBOX_PREPARATION_PID_DENIAL stage=%s reason=%s previous_release=ready", environment.StageSandboxConfirmation, observed.Work.ReasonCode)
}

func finishConfirmationFixture(t *testing.T, ctx context.Context, store *mongodb.Store, profile environment.Profile, claim environment.PreparationWork, result environment.ProbeResult) {
	t.Helper()
	failure := &tools.Failure{Class: tools.FailureConfiguration, Code: result.Code, Stage: environment.StageSandboxConfirmation, Message: result.Reason}
	if ok, err := store.FinishEnvironmentPreparation(ctx, profile, claim, failure, time.Now().UTC()); err != nil || !ok {
		t.Fatalf("save confirmation failure: %t %v", ok, err)
	}
}

func logEnvironmentBuildInput(t *testing.T, profile string, a tools.Artifact) {
	t.Helper()
	var input tools.MiseFrozenInput
	if json.Unmarshal(a.BuildInput, &input) != nil || a.Environment == nil {
		t.Logf("PANDBOX_ENV_BUILD_INPUT profile=%s key=%s generation=%d digest=%s input_unavailable=true", profile, a.BuildKey, a.Generation, a.BuildInputDigest)
		return
	}
	dependencies, _ := json.Marshal(input.DependencyLocks)
	selections := make([]string, 0, len(a.Environment.Tools))
	for _, tool := range a.Environment.Tools {
		selections = append(selections, fmt.Sprintf("%s %s %s %s %s", tool.ID, tool.Version, tool.Backend, tool.SourceIdentity, tool.SourceDigest))
	}
	t.Logf("PANDBOX_ENV_BUILD_INPUT profile=%s key=%s generation=%d digest=%s config_sha256=%x lock_sha256=%x dependency_locks_sha256=%x browser_package_sha256=%x browser_lock_sha256=%x tools=%q browser=%+v",
		profile, a.BuildKey, a.Generation, a.BuildInputDigest, sha256.Sum256(input.Config), sha256.Sum256(input.Lock),
		sha256.Sum256(dependencies), sha256.Sum256(input.BrowserPackage), sha256.Sum256(input.BrowserLock), selections, a.Environment.Browser)
}

func logEnvironmentBuildFailure(t *testing.T, key string, failure tools.Failure) {
	t.Helper()
	// Buildx emits raw JSON envelopes as well as a plain final error. Decode
	// embedded logs for matching, then report only fixed markers.
	var evidence strings.Builder
	for _, line := range strings.Split(failure.Details, "\n") {
		var progress struct {
			Vertexes []struct {
				Name  string
				Error string
			}
			Logs []struct{ Data []byte }
		}
		if json.Unmarshal([]byte(line), &progress) != nil {
			evidence.WriteString(line)
			evidence.WriteByte('\n')
			continue
		}
		for _, vertex := range progress.Vertexes {
			if vertex.Error != "" {
				fmt.Fprintln(&evidence, vertex.Name, vertex.Error)
			}
		}
		for _, entry := range progress.Logs {
			evidence.Write(entry.Data)
		}
	}
	summary := strings.ToLower(evidence.String())
	var markers []string
	for _, marker := range []string{
		"mise --no-hooks install --locked", "mise --no-hooks --locked env", "workspace-installation.mjs",
		"npm ci", "install --with-deps chromium", "apt-get install", "exporting", "failed to solve",
		"aube", "frozen lockfile", "lockfile digest", "npm backend", "registry.npmjs.org", "missing lockfile", "failed to extract",
		"checksum", "signature verification", "digest mismatch", "size mismatch", "rate limit", "too many requests",
		"401 unauthorized", "403 forbidden", "404 not found", "status code 429", "download failed", "no such file",
		"connection reset", "connection refused", "could not resolve", "timed out", "unexpected eof", "certificate",
		"no space left", "permission denied",
	} {
		if strings.Contains(summary, marker) {
			markers = append(markers, marker)
		}
	}
	t.Logf("PANDBOX_ENV_BUILD_FAILURE key=%s generation=%d stage=%s code=%s detail_available=%t markers=%q",
		key, failure.Generation, failure.Stage, failure.Code, failure.Details != "", markers)
}
