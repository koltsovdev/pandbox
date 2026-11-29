//go:build toolintegration

package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/config"
	"github.com/koltsovdev/pandbox/internal/testutil/preparationmeasurement"
)

func TestBuildxBuilderColdBuildsProductionToolRecipes(t *testing.T) {
	base := os.Getenv("PANDBOX_TEST_SANDBOX_IMAGE")
	if base == "" {
		t.Skip("sandbox image is required")
	}
	platform := "linux/" + runtime.GOARCH
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	builder := BuildxBuilder{OwnerScope: "tool-worker-cold-build"}
	var err error
	base, err = ResolveLocalImage(ctx, "docker", base)
	if err != nil {
		t.Fatal(err)
	}

	codexRelease := Release{Tool: "codex", Version: "0.153.1", SourceIdentity: "https://registry.npmjs.org/@openai/codex/-/codex-0.153.1.tgz", SourceURL: "https://registry.npmjs.org/@openai/codex/-/codex-0.153.1.tgz", Integrity: "sha512-d5txIVzNIkZnAmCiqxksAACqm+xUvq83YGKd3YYAF9ISXWkC7hsiPXpSD24ypKOqpvbZiScMSq0e0p4TycczNw=="}
	serviceConfig := ServiceConfig{BaseImage: base, Platform: platform, RecipeRevision: CurrentRecipeRevision}
	codex := Artifact{BuildKey: BuildKey(codexRelease, serviceConfig), Tool: "codex", Version: codexRelease.Version, SourceIdentity: codexRelease.SourceIdentity, SourceURL: codexRelease.SourceURL, Integrity: codexRelease.Integrity, Platform: platform, BaseImage: base, RecipeRevision: CurrentRecipeRevision}
	image := coldBuildWithWorker(t, ctx, builder, codex)
	tagBuiltImage(t, ctx, image, os.Getenv("PANDBOX_TEST_CODEX_OUTPUT_IMAGE"))

	checksum := "173cc61ea94c562f2ccd831f320d25b73982192e82810064552282482e3713ea"
	if runtime.GOARCH == "arm64" {
		checksum = "3e59a0c5db5b281c552543cc1018873ecdd551b07737cfdb932c6543aa39d88c"
	}
	glabRelease := Release{Tool: "gitlab-cli", Version: "1.116.0", SourceIdentity: "gitlab-cli:v1.116.0", SourceURL: "https://gitlab.com/gitlab-org/cli/-/releases/v1.116.0/downloads/glab_1.116.0_linux_" + runtime.GOARCH + ".tar.gz", Integrity: checksum}
	glab := Artifact{BuildKey: BuildKey(glabRelease, serviceConfig), Tool: "gitlab-cli", Version: glabRelease.Version, SourceIdentity: glabRelease.SourceIdentity, SourceURL: glabRelease.SourceURL, Integrity: glabRelease.Integrity, Platform: platform, BaseImage: base, RecipeRevision: CurrentRecipeRevision}
	image = coldBuildWithWorker(t, ctx, builder, glab)
	tagBuiltImage(t, ctx, image, os.Getenv("PANDBOX_TEST_GLAB_OUTPUT_IMAGE"))
}

func TestBuildAttemptCleanupCannotRemoveNewerSmokeContainer(t *testing.T) {
	image := os.Getenv("PANDBOX_TEST_SANDBOX_IMAGE")
	if image == "" {
		t.Skip("sandbox image is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	testScope := fmt.Sprintf("tool-worker-attempt-%d", time.Now().UnixNano())
	base := Artifact{BuildKey: sha256Hex([]byte(testScope)), Claimant: "worker-a", Generation: 1}
	newer := base
	newer.Claimant, newer.Generation = "worker-b", 2
	if smokeContainerName(base) == smokeContainerName(newer) {
		t.Fatal("separate lease attempts share a smoke-container name")
	}

	create := func(artifact Artifact, start bool) string {
		t.Helper()
		args := []string{"create", "--name", smokeContainerName(artifact),
			"--label", "io.pandbox.tool-smoke=true",
			"--label", "io.pandbox.tool-owner=" + testScope,
			"--label", "io.pandbox.tool-build-key=" + artifact.BuildKey,
			"--label", "io.pandbox.tool-attempt=" + buildAttemptIdentity(artifact),
			"--label", "io.pandbox.tool-claimant=" + artifact.Claimant,
			"--label", fmt.Sprintf("io.pandbox.tool-generation=%d", artifact.Generation)}
		resourceLabels := map[string]string{}
		if raw := os.Getenv("PANDBOX_RESOURCE_LABELS"); raw != "" {
			if err := json.Unmarshal([]byte(raw), &resourceLabels); err != nil {
				t.Fatalf("decode PANDBOX_RESOURCE_LABELS: %v", err)
			}
		}
		for label, value := range resourceLabels {
			args = append(args, "--label", label+"="+value)
		}
		args = append(args, "--entrypoint", "/bin/sh", image, "-ceu", "sleep 60")
		output, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("create smoke container: %v: %s", err, output)
		}
		containerID := strings.TrimSpace(string(output))
		t.Cleanup(func() {
			cleanupCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_, _ = exec.CommandContext(cleanupCtx, "docker", "rm", "-f", containerID).CombinedOutput()
		})
		if start {
			if output, err := exec.CommandContext(ctx, "docker", "start", containerID).CombinedOutput(); err != nil {
				t.Fatalf("start smoke container: %v: %s", err, output)
			}
		}
		return containerID
	}
	// The old resource models Docker ContainerCreate succeeding before the CLI
	// can publish --cidfile. The replacement attempt is already live and must
	// survive recovery of that accepted-but-unreceipted resource.
	oldID, newID := create(base, false), create(newer, true)
	if err := cleanupStaleSmokeContainers(ctx, "docker", testScope, newer); err != nil {
		t.Fatal(err)
	}
	if output, err := exec.CommandContext(ctx, "docker", "container", "inspect", newID).CombinedOutput(); err != nil {
		t.Fatalf("stale-attempt recovery removed the newer smoke container: %v: %s", err, output)
	}
	if output, err := exec.CommandContext(ctx, "docker", "container", "inspect", oldID).CombinedOutput(); err == nil {
		t.Fatalf("old smoke container still exists after exact-ID cleanup: %s", output)
	}
}

func TestBuildxBuilderCapabilityReprobeCopiesArchiveAcrossDaemonBoundary(t *testing.T) {
	image, immutableImage := os.Getenv("PANDBOX_TEST_CODEX_AUTH_IMAGE"), os.Getenv("PANDBOX_TEST_CODEX_AUTH_REF")
	if image == "" || immutableImage == "" {
		t.Skip("Codex auth image and immutable registry reference are required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	if !strings.HasPrefix(immutableImage, "sha256:") {
		t.Fatalf("invalid immutable Codex image reference %q", immutableImage)
	}
	output, err := exec.CommandContext(ctx, "docker", "image", "inspect", "--format", "{{.Id}}", image).CombinedOutput()
	if err != nil || !strings.HasPrefix(strings.TrimSpace(string(output)), "sha256:") {
		t.Fatalf("resolve local Codex fixture: %v: %s", err, output)
	}
	// This path exists only inside the worker-test container. The Docker daemon
	// cannot resolve it as a bind source, which is the production Compose
	// topology that the archive-copy transport must support.
	workerTemp := filepath.Join(t.TempDir(), "worker-container-only")
	if err := os.MkdirAll(workerTemp, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", workerTemp)
	resourceLabels, err := config.LoadResourceLabels(os.Getenv)
	if err != nil {
		t.Fatalf("load production resource labels: %v", err)
	}
	if len(resourceLabels) == 0 {
		t.Fatal("production resource labels are required")
	}
	for _, test := range []struct {
		name    string
		profile string
	}{
		{name: "single capability retry", profile: CodexProbeProfileV3},
		{name: "legacy profile migration", profile: CodexProbeProfileV2},
	} {
		t.Run(test.name, func(t *testing.T) {
			measurement := preparationmeasurement.New(t)
			scope := fmt.Sprintf("tool-worker-capability-%s-%d", strings.ReplaceAll(test.name, " ", "-"), time.Now().UnixNano())
			artifact := Artifact{
				BuildKey: sha256Hex([]byte(scope)), Tool: "codex", Version: "0.154.0", Platform: "linux/" + runtime.GOARCH,
				BaseImage: "production-compose-boundary", RecipeRevision: CurrentRecipeRevision, SourceIdentity: "npm:0.154.0",
				Integrity: "sha512-production-compose-boundary", BuildInputDigest: sha256Hex([]byte("frozen-input")), Image: immutableImage,
				Status: ArtifactReady, CapabilityRetryClaimant: "worker-container", CapabilityRetryGeneration: 1,
			}
			evidence := testArtifactEvidence(artifact)
			evidence.ProbeProfile = test.profile
			engine, engineErr := (BuildxBuilder{}).engineIdentity(ctx)
			if engineErr != nil {
				t.Fatal(engineErr)
			}
			engine.ImageID = immutableImage
			evidence.LocalImage = engine
			evidence.Codex.PlainTUI = CapabilityResult{Status: CapabilityProbeError, ReasonCode: "transient_probe_timeout"}
			evidence.Codex.Observer = CapabilityResult{Status: CapabilityProbeError, ReasonCode: "transient_observer_timeout"}
			encoded, err := json.Marshal(evidence)
			if err != nil {
				t.Fatal(err)
			}
			artifact.Evidence = string(encoded)
			artifact.LocalImage = proofLocalTest(artifact.Evidence)
			updated, err := (BuildxBuilder{DockerBinary: measurement.Docker, OwnerScope: scope, ImageLabels: resourceLabels}).ReprobeCapabilities(ctx, artifact)
			measurement.AssertWorker(t, "capability")
			if err != nil {
				t.Fatal(err)
			}
			proof, err := ParseArtifactEvidence(updated)
			if err != nil || proof.Image != immutableImage || proof.ProbeProfile != CodexProbeProfileV3 || proof.Codex == nil || proof.Codex.PlainTUI.Status != CapabilityVerified || proof.Codex.ManagedExec.Status != CapabilityVerified {
				capabilities, _ := json.Marshal(proof.Codex)
				t.Fatalf("reprobe proof = %+v capabilities=%s err=%v", proof, capabilities, err)
			}
			if err := validateCodexCapabilityReport(*proof.Codex); err != nil {
				t.Fatal(err)
			}
			if proof.Codex.Observer.Status == CapabilityVerified && (proof.Codex.Observer.AdapterContract != CodexObserverContractV1 || proof.Codex.Observer.MetadataProvider != CodexObserverProviderV1) {
				t.Fatalf("observer contract lost: %+v", proof.Codex.Observer)
			}
			t.Logf("archive capability runner: immutable image=%s; observer=%s reason=%s; production copy/readback", immutableImage, proof.Codex.Observer.Status, proof.Codex.Observer.ReasonCode)
			probeArtifact := artifact
			probeArtifact.Claimant, probeArtifact.Generation = artifact.CapabilityRetryClaimant, artifact.CapabilityRetryGeneration
			remaining, err := exec.CommandContext(ctx, "docker", "ps", "-aq", "--filter", "label=io.pandbox.tool-owner="+scope, "--filter", "label=io.pandbox.tool-attempt="+buildAttemptIdentity(probeArtifact)).CombinedOutput()
			if err != nil || strings.TrimSpace(string(remaining)) != "" {
				t.Fatalf("capability reprobe cleanup: remaining=%q err=%v", remaining, err)
			}
		})
	}
}

func TestBuildxBuilderCapabilityReprobeCrashIsExternallyRecoverable(t *testing.T) {
	image := os.Getenv("PANDBOX_TEST_CODEX_AUTH_REF")
	scope, fence := os.Getenv("PANDBOX_TEST_CRASH_LOGICAL_SCOPE"), os.Getenv("PANDBOX_TEST_CRASH_LOGICAL_FENCE")
	exactOwner, previousOwner := os.Getenv("PANDBOX_TEST_CRASH_LOGICAL_EXACT_OWNER"), os.Getenv("PANDBOX_TEST_CRASH_LOGICAL_PREVIOUS_OWNER")
	if image == "" || scope == "" || fence == "" || exactOwner == "" || previousOwner == "" {
		t.Skip("immutable image and logical crash-recovery identities are required")
	}
	if os.Getenv("PANDBOX_TEST_REPROBE_CRASH_CHILD") == "1" {
		runCapabilityReprobeCrashChild(t, image, scope, fence, os.Getenv("PANDBOX_TEST_CRASH_OWNER"))
		return
	}

	realDocker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal(err)
	}
	resourceLabels, err := config.LoadResourceLabels(os.Getenv)
	if err != nil {
		t.Fatalf("load production resource labels: %v", err)
	}
	for _, key := range []string{"io.pandbox.resource.managed", "io.pandbox.resource.scope", "io.pandbox.resource.owner", "io.pandbox.resource.fence"} {
		if resourceLabels[key] == "" {
			t.Fatalf("production resource label %s is required", key)
		}
	}
	for _, owner := range []string{exactOwner, previousOwner} {
		t.Run(owner, func(t *testing.T) {
			directory := t.TempDir()
			marker := filepath.Join(directory, "created")
			wrapper := filepath.Join(directory, "docker")
			script := `#!/bin/sh
if [ "$1" = create ]; then
  "$PANDBOX_REAL_DOCKER" "$@" || exit $?
  : > "$PANDBOX_CRASH_MARKER"
  sleep 300
  exit 99
fi
exec "$PANDBOX_REAL_DOCKER" "$@"
`
			if err := os.WriteFile(wrapper, []byte(script), 0o755); err != nil {
				t.Fatal(err)
			}
			command := exec.Command(os.Args[0], "-test.run=^TestBuildxBuilderCapabilityReprobeCrashIsExternallyRecoverable$")
			command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			command.Env = append(os.Environ(),
				"PANDBOX_TEST_REPROBE_CRASH_CHILD=1",
				"PANDBOX_TEST_CRASH_OWNER="+owner,
				"PANDBOX_TEST_CRASH_DOCKER="+wrapper,
				"PANDBOX_REAL_DOCKER="+realDocker,
				"PANDBOX_CRASH_MARKER="+marker,
			)
			if err := command.Start(); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(30 * time.Second)
			for {
				if _, err := os.Stat(marker); err == nil {
					break
				}
				if time.Now().After(deadline) {
					_ = syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
					_ = command.Wait()
					t.Fatal("capability reprobe did not create its container")
				}
				time.Sleep(50 * time.Millisecond)
			}
			if err := syscall.Kill(-command.Process.Pid, syscall.SIGKILL); err != nil {
				t.Fatal(err)
			}
			_ = command.Wait()

			containers, err := exec.Command("docker", "ps", "-aq",
				"--filter", "label=io.pandbox.resource.managed="+resourceLabels["io.pandbox.resource.managed"],
				"--filter", "label=io.pandbox.resource.scope="+resourceLabels["io.pandbox.resource.scope"],
				"--filter", "label=io.pandbox.resource.owner="+resourceLabels["io.pandbox.resource.owner"],
				"--filter", "label=io.pandbox.resource.fence="+resourceLabels["io.pandbox.resource.fence"],
				"--filter", "label=io.pandbox.test.scheduler.managed=true",
				"--filter", "label=io.pandbox.test.scheduler.scope="+scope,
				"--filter", "label=io.pandbox.test.scheduler.owner="+owner,
				"--filter", "label=io.pandbox.test.scheduler.fence="+fence,
				"--filter", "label=io.pandbox.tool-smoke=true").CombinedOutput()
			if err != nil || strings.TrimSpace(string(containers)) == "" {
				t.Fatalf("terminated reprobe did not leave an externally recoverable container: ids=%q err=%v", containers, err)
			}
		})
	}
}

func runCapabilityReprobeCrashChild(t *testing.T, image, scope, fence, owner string) {
	t.Helper()
	if owner == "" {
		t.Fatal("crash owner is required")
	}
	artifact := Artifact{
		BuildKey: sha256Hex([]byte(owner)), Tool: "codex", Version: "0.154.0", Platform: "linux/" + runtime.GOARCH,
		BaseImage: "production-compose-boundary", RecipeRevision: CurrentRecipeRevision, SourceIdentity: "npm:0.154.0",
		Integrity: "sha512-production-compose-boundary", BuildInputDigest: sha256Hex([]byte("frozen-input")), Image: image,
		Status: ArtifactReady, CapabilityRetryClaimant: "worker-crash", CapabilityRetryGeneration: 1,
	}
	evidence := testArtifactEvidence(artifact)
	evidence.ProbeProfile = CodexProbeProfileV3
	engine, engineErr := (BuildxBuilder{}).engineIdentity(context.Background())
	if engineErr != nil {
		t.Fatal(engineErr)
	}
	engine.ImageID = image
	evidence.LocalImage = engine
	evidence.Codex.PlainTUI = CapabilityResult{Status: CapabilityProbeError, ReasonCode: "transient_probe_timeout"}
	encoded, err := json.Marshal(evidence)
	if err != nil {
		t.Fatal(err)
	}
	artifact.Evidence = string(encoded)
	artifact.LocalImage = proofLocalTest(artifact.Evidence)
	labels, err := config.LoadResourceLabels(os.Getenv)
	if err != nil || len(labels) == 0 {
		t.Fatalf("load production resource labels: labels=%v err=%v", labels, err)
	}
	labels["io.pandbox.test.scheduler.managed"] = "true"
	labels["io.pandbox.test.scheduler.scope"] = scope
	labels["io.pandbox.test.scheduler.owner"] = owner
	labels["io.pandbox.test.scheduler.fence"] = fence
	_, err = (BuildxBuilder{DockerBinary: os.Getenv("PANDBOX_TEST_CRASH_DOCKER"), OwnerScope: owner, ImageLabels: labels}).ReprobeCapabilities(context.Background(), artifact)
	if err == nil {
		t.Fatal("crash boundary unexpectedly completed")
	}
}

func coldBuildWithWorker(t *testing.T, ctx context.Context, builder BuildxBuilder, artifact Artifact) string {
	t.Helper()
	repository := &coldBuildRepository{artifact: artifact}
	worker, err := NewWorker(repository, []ReleaseProvider{providerStub{}}, builder, WorkerConfig{BuildTimeout: 14 * time.Minute, Lease: 15 * time.Minute, Service: ServiceConfig{BaseImage: artifact.BaseImage}})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.BuildOne(ctx); err != nil {
		t.Fatal(err)
	}
	if repository.completed.Image == "" || repository.completed.Status != ArtifactReady {
		t.Fatalf("artifact was not published: %+v", repository.completed)
	}
	return repository.completed.Image
}

func tagBuiltImage(t *testing.T, ctx context.Context, image, tag string) {
	t.Helper()
	if tag == "" {
		t.Fatal("cold-build output tag is required")
	}
	if output, err := exec.CommandContext(ctx, "docker", "image", "tag", image, tag).CombinedOutput(); err != nil {
		t.Fatalf("tag cold-built image: %v: %s", err, output)
	}
}

type coldBuildRepository struct{ artifact, completed Artifact }

func (r *coldBuildRepository) PublishCoreMetadata(context.Context, string, []Release) error {
	return nil
}
func (r *coldBuildRepository) ClaimArtifact(context.Context, string, time.Duration) (Artifact, bool, error) {
	value := r.artifact
	value.Status, value.Generation, value.Claimant = ArtifactBuilding, 1, "worker"
	r.artifact = value
	return value, true, nil
}
func (r *coldBuildRepository) AdvanceArtifact(context.Context, string, string, int64, string, string) (bool, error) {
	return true, nil
}
func (r *coldBuildRepository) FreezeArtifactBuildInput(_ context.Context, _ string, _ string, _ int64, input []byte, digest string) (Artifact, bool, error) {
	r.artifact.BuildInput, r.artifact.BuildInputDigest = input, digest
	return r.artifact, true, nil
}
func (r *coldBuildRepository) CompleteArtifact(_ context.Context, _ string, _ string, _ int64, image, evidence string) (bool, error) {
	r.completed = r.artifact
	r.completed.Status, r.completed.Image, r.completed.Evidence = ArtifactReady, image, evidence
	return true, nil
}
func (r *coldBuildRepository) FailArtifact(context.Context, string, string, int64, string) (bool, error) {
	return true, nil
}
func (r *coldBuildRepository) EnsureArtifact(context.Context, Artifact, int) (Artifact, bool, error) {
	return Artifact{}, false, nil
}
