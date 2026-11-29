package tools

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/preparationlimits"
	runtimeagent "github.com/koltsovdev/pandbox/runtime-agent"
)

// The dependency stage contains only frozen acquisition inputs. Current
// activation and verification are deliberately outside its identity and layers.
const workspaceDependencyDockerfile = `USER root
COPY mise /usr/local/bin/mise
COPY mise.toml mise.lock /opt/pandbox/environment/build/
COPY .mise/ /opt/pandbox/environment/build/.mise/
COPY browser/package.json browser/package-lock.json /opt/pandbox/environment/browser/
ARG BROWSER_VERSION
ARG GO_PREREQUISITES
RUN if [ "$GO_PREREQUISITES" = "1" ]; then apt-get update && apt-get install -y --no-install-recommends build-essential && rm -rf /var/lib/apt/lists/*; fi
COPY workspace-installation.mjs /opt/pandbox/environment/workspace-installation.mjs
COPY workspace-installation-inputs.json /opt/pandbox/environment/installation-inputs.json
RUN set -eu; chmod 0755 /usr/local/bin/mise; \
    mkdir -p /tmp/pandbox-mise-home; cd /opt/pandbox/environment/build; \
    export HOME=/tmp/pandbox-mise-home XDG_CONFIG_HOME=/tmp/pandbox-mise-home/config MISE_ALL_COMPILE=0 MISE_NODE_COMPILE=0 MISE_USE_VERSIONS_HOST=0; \
    export MISE_DATA_DIR=/opt/pandbox/environment/data MISE_CACHE_DIR=/opt/pandbox/environment/cache MISE_CONFIG_DIR=/opt/pandbox/environment/build MISE_STATE_DIR=/tmp/pandbox-mise-state MISE_CONFIG_FILE=/opt/pandbox/environment/build/mise.toml MISE_TRUSTED_CONFIG_PATHS=/opt/pandbox/environment/build; \
    /usr/local/bin/mise --no-hooks install --locked; \
    rm -rf /opt/pandbox/environment/cache /tmp/pandbox-mise-state /tmp/pandbox-mise-home
RUN set -eu; if [ -n "${BROWSER_VERSION:-}" ]; then \
      npm_config_cache=/tmp/pandbox-browser-npm-cache /usr/local/bin/npm ci --ignore-scripts --omit=dev --no-audit --no-fund --prefix /opt/pandbox/environment/browser; \
    fi; \
    rm -rf /tmp/pandbox-browser-npm-cache
RUN if [ -n "${BROWSER_VERSION:-}" ]; then PLAYWRIGHT_BROWSERS_PATH=/opt/pandbox/environment/browsers /usr/local/bin/node /opt/pandbox/environment/browser/node_modules/playwright/cli.js install --with-deps chromium; fi
RUN --network=none set -eu; \
    mkdir -p /tmp/pandbox-mise-home; cd /opt/pandbox/environment/build; \
    export HOME=/tmp/pandbox-mise-home XDG_CONFIG_HOME=/tmp/pandbox-mise-home/config MISE_ALL_COMPILE=0 MISE_NODE_COMPILE=0 MISE_USE_VERSIONS_HOST=0; \
    export MISE_DATA_DIR=/opt/pandbox/environment/data MISE_CACHE_DIR=/opt/pandbox/environment/cache MISE_CONFIG_DIR=/opt/pandbox/environment/build MISE_STATE_DIR=/tmp/pandbox-mise-state MISE_CONFIG_FILE=/opt/pandbox/environment/build/mise.toml MISE_TRUSTED_CONFIG_PATHS=/opt/pandbox/environment/build; \
    /usr/local/bin/node /opt/pandbox/environment/workspace-installation.mjs; \
    rm -rf /opt/pandbox/environment/cache /tmp/pandbox-mise-state /tmp/pandbox-mise-home
RUN set -eu; \
    mkdir -p /tmp/pandbox-mise-home; cd /opt/pandbox/environment/build; \
    export HOME=/tmp/pandbox-mise-home XDG_CONFIG_HOME=/tmp/pandbox-mise-home/config MISE_ALL_COMPILE=0 MISE_NODE_COMPILE=0 MISE_USE_VERSIONS_HOST=0; \
    export MISE_DATA_DIR=/opt/pandbox/environment/data MISE_CACHE_DIR=/opt/pandbox/environment/cache MISE_CONFIG_DIR=/opt/pandbox/environment/build MISE_STATE_DIR=/tmp/pandbox-mise-state MISE_CONFIG_FILE=/opt/pandbox/environment/build/mise.toml MISE_TRUSTED_CONFIG_PATHS=/opt/pandbox/environment/build; \
    /usr/local/bin/mise --no-hooks --locked env --json > /opt/pandbox/environment/installation-env.json; \
    rm -rf /opt/pandbox/environment/cache /tmp/pandbox-mise-state /tmp/pandbox-mise-home
RUN set -eu; \
    mkdir -p /home/sandbox/.cache/go-build /home/sandbox/go/pkg/mod; chown -R 1000:1000 /home/sandbox/.cache /home/sandbox/go; chmod 0700 /home/sandbox/.cache /home/sandbox/go; \
    chown -R root:root /opt/pandbox/environment; chmod -R go-w /opt/pandbox/environment; chmod -R a+rX /opt/pandbox/environment
`

const workspaceRuntimeStage = "FROM ${BASE_IMAGE} AS current-runtime\n"

const workspaceRuntimeCopies = `COPY --from=current-runtime /opt/pandbox/runtime/ /opt/pandbox/runtime/
COPY --from=current-runtime /etc/profile.d/pandbox-tools.sh /etc/profile.d/pandbox-tools.sh
COPY --from=current-runtime /etc/claude-code/ /etc/claude-code/
`

const workspaceEnvironmentDockerfile = `ARG BASE_IMAGE
ARG PREREQUISITE_IMAGE
` + workspaceRuntimeStage + `FROM ${PREREQUISITE_IMAGE} AS dependencies
` + workspaceDependencyDockerfile + `
FROM dependencies
USER root
` + workspaceRuntimeCopies + `COPY --chmod=0444 workspace-checks.json /opt/pandbox/environment/checks.json
COPY workspace-verify.mjs /opt/pandbox/runtime/workspace-verify.mjs
ARG BROWSER_VERSION
RUN set -eu; usermod --shell "$(/usr/local/bin/node -p 'const p=require("/opt/pandbox/runtime/process-profile.json"); p.login_shell || p.shell')" sandbox; \
    browser=0; if [ -n "${BROWSER_VERSION:-}" ]; then browser=1; fi; \
    chmod 0644 /opt/pandbox/runtime/process-profile.json /opt/pandbox/runtime/process-profile.sh; \
    /usr/local/bin/node /opt/pandbox/runtime/workspace-activation.mjs /opt/pandbox/runtime/process-profile.json /opt/pandbox/runtime/process-profile.sh /opt/pandbox/environment/installation-env.json "$browser"; \
    chmod 0444 /opt/pandbox/runtime/process-profile.json /opt/pandbox/runtime/process-profile.sh /opt/pandbox/runtime/workspace-verify.mjs
ARG PANDBOX_DEPENDENCY_KEY
LABEL io.pandbox.dependencies.key=${PANDBOX_DEPENDENCY_KEY}
ARG FROZEN_BASE_IMAGE
ARG PANDBOX_BUILD_KEY
ARG RUNTIME_PROTOCOL
ARG RUNTIME_CONTRACT
LABEL io.pandbox.environment.base-image=${FROZEN_BASE_IMAGE} io.pandbox.environment.build-key=${PANDBOX_BUILD_KEY} \
    io.pandbox.runtime.protocol=${RUNTIME_PROTOCOL} io.pandbox.runtime.contract=${RUNTIME_CONTRACT}
ENV PANDBOX_PROCESS_PROFILE=/opt/pandbox/runtime/process-profile.json \
    PANDBOX_SUPERVISOR=/opt/pandbox/runtime/bin/pandbox-supervisor
USER sandbox
WORKDIR /workspace
ENTRYPOINT []
CMD ["/bin/bash"]
`

const (
	miseInstallerVersion = "2026.9.16"
	miseAMD64SHA256      = "9ad8d3d9fae9769bb9b388921934cebfa1f509d9ce74d7b4c6b05ac4313a867d"
	miseARM64SHA256      = "8ec6b648184928d8d48a43af445d2a781897cf4c4d508442b4ddd3392abb11c9"
)

func WorkspaceInstallerIdentity(platform string) (string, error) {
	switch platform {
	case "linux/amd64":
		return "mise:" + miseInstallerVersion + ":sha256:" + miseAMD64SHA256, nil
	case "linux/arm64":
		return "mise:" + miseInstallerVersion + ":sha256:" + miseARM64SHA256, nil
	default:
		return "", errors.New("unsupported workspace installation platform")
	}
}

// The content hash changes with the Dockerfile and with behavioral probe
// inputs. A UI-only commit leaves this build identity untouched.
func WorkspaceBuildContract() string {
	h := sha256.New()
	h.Write([]byte("local-engine-artifact-v1\x00"))
	h.Write([]byte(workspaceEnvironmentDockerfile))
	for _, input := range [][]byte{workspaceActivation, workspaceVerify, workspaceInstallation, workspaceVerificationContract, runtimeagent.ClaudeCapabilityProbe, runtimeagent.ClaudeProviderFixture, runtimeagent.ClaudeProbeProcess, runtimeagent.ClaudeTUIProbe, runtimeagent.ClaudeProbeTimeout, runtimeagent.ProjectPreparation, runtimeagent.EnvironmentContext, runtimeagent.FailureDiagnostics, runtimeagent.ProbeFailureLoader, codexCapabilityProbeRunner, codexAuthConsumerProbe, codexAuthProbeResult, codexAuthTUIProbe, codexAuthAppServerProbe, codexAuthOwnerProbe} {
		h.Write(input)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (b BuildxBuilder) buildWorkspaceEnvironment(ctx context.Context, artifact Artifact) (string, string, error) {
	resolution := artifact.Environment
	if resolution == nil || artifact.Kind != ArtifactWorkspaceEnvironment || resolution.BuildContract != WorkspaceBuildContract() || artifact.BuildKey != resolution.WorkspaceBuildKey || artifact.Platform != resolution.Platform || artifact.BaseImage != resolution.BaseImage {
		return "", "", &ClassifiedError{Class: FailureConfiguration, Code: "build_contract_mismatch", Stage: "build_preflight", Message: "Worker does not understand the frozen workspace build contract"}
	}
	key, fingerprint, err := resolution.Identity()
	if err != nil || key != artifact.BuildKey || fingerprint != resolution.EnvironmentFingerprint {
		return "", "", errors.New("workspace artifact identity is inconsistent")
	}
	if artifact.BuildInputDigest == "" || artifact.BuildInputDigest != sha256Hex(artifact.BuildInput) || resolution.BuildInputDigest != artifact.BuildInputDigest {
		return "", "", errors.New("frozen workspace installer input is missing or corrupt")
	}
	var input MiseFrozenInput
	if err := json.Unmarshal(artifact.BuildInput, &input); err != nil || len(input.Config) == 0 || len(input.Lock) == 0 {
		return "", "", errors.New("invalid frozen mise build input")
	}
	if err := validateMiseDependencyLocks(input); err != nil {
		return "", "", err
	}
	if resolution.Browser != nil && (len(input.BrowserPackage) == 0 || len(input.BrowserLock) == 0 || resolution.Browser.Version == "" || resolution.Browser.Integrity == "") {
		return "", "", errors.New("frozen Playwright browser input is incomplete")
	}
	if artifact.Platform != "linux/"+runtime.GOARCH {
		return "", "", errors.New("workspace build requires a native worker for its platform")
	}
	installer, err := WorkspaceInstallerIdentity(artifact.Platform)
	if err != nil || installer != resolution.InstallerIdentity {
		return "", "", errors.New("workspace installer identity changed")
	}
	binary := b.DockerBinary
	if binary == "" {
		binary = "docker"
	}
	owner := strings.TrimSpace(b.OwnerScope)
	if owner == "" {
		return "", "", errors.New("workspace build owner scope is required")
	}
	if err := cleanupStaleSmokeContainers(ctx, binary, owner, artifact); err != nil {
		return "", "", err
	}
	directory, err := os.MkdirTemp("", "pandbox-environment-build-")
	if err != nil {
		return "", "", err
	}
	defer os.RemoveAll(directory)
	var args []string
	var localInputs []string
	var inputIDs map[string]string
	recovering := artifact.Attempt.ResumesWithoutNewSolve()
	if !recovering {
		baseMetadata, err := workspaceBaseMetadata(ctx, binary, artifact.BaseImage)
		if err != nil {
			return "", "", err
		}
		prerequisiteID, err := b.workspacePrerequisite(ctx, baseMetadata.Prerequisite, artifact.Platform)
		if err != nil {
			return "", "", err
		}
		installationJSON, err := workspaceInstallationInputs(resolution)
		if err != nil {
			return "", "", err
		}
		dependencyKey, err := workspaceDependencyKey(artifact.Platform, baseMetadata.Prerequisite, installer, input, installationJSON, workspaceGoPrerequisites(artifact))
		if err != nil {
			return "", "", err
		}
		b.workspaceCacheKey = dependencyKey
		if err := writeWorkspaceContext(directory, installer, input, resolution, installationJSON); err != nil {
			return "", "", err
		}
		attempt := buildAttemptIdentity(artifact)
		baseAlias := "pandbox-build-base:" + attempt[:32]
		if output, err := runOwnedCommand(ctx, exec.Command(binary, "image", "tag", artifact.BaseImage, baseAlias)); err != nil {
			return "", "", fmt.Errorf("alias frozen base image: %w: %s", err, boundedCommandOutput(output))
		}
		defer func() {
			removeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, _ = runOwnedCommand(removeCtx, exec.Command(binary, "image", "rm", baseAlias))
		}()
		args = []string{"--platform", artifact.Platform, "--build-arg", "BASE_IMAGE=" + baseAlias, "--build-arg", "FROZEN_BASE_IMAGE=" + artifact.BaseImage, "--build-arg", "PANDBOX_BUILD_KEY=" + artifact.BuildKey}
		prerequisiteAlias := "pandbox-build-prerequisite:" + attempt[:32]
		if output, err := runOwnedCommand(ctx, exec.Command(binary, "image", "tag", prerequisiteID, prerequisiteAlias)); err != nil {
			return "", "", fmt.Errorf("alias immutable prerequisite: %w: %s", err, boundedCommandOutput(output))
		}
		defer func() {
			removeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, _ = runOwnedCommand(removeCtx, exec.Command(binary, "image", "rm", prerequisiteAlias))
		}()
		args = append(args, "--build-arg", "GO_PREREQUISITES="+workspaceGoPrerequisites(artifact),
			"--build-arg", "PREREQUISITE_IMAGE="+prerequisiteAlias,
			"--build-arg", "PANDBOX_DEPENDENCY_KEY="+dependencyKey,
			"--build-arg", "RUNTIME_PROTOCOL="+baseMetadata.Protocol,
			"--build-arg", "RUNTIME_CONTRACT="+baseMetadata.Contract)
		localInputs = []string{baseAlias, prerequisiteAlias}
		inputIDs = map[string]string{baseAlias: artifact.BaseImage, prerequisiteAlias: prerequisiteID}
		if resolution.Browser != nil {
			args = append(args, "--build-arg", "BROWSER_VERSION="+resolution.Browser.Version)
		}

	}
	local, err := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: artifact, Directory: directory, Arguments: args, Inputs: localInputs, InputIDs: inputIDs})
	if err != nil {
		return "", "", err
	}
	image := local.ImageID
	verificationStarted := time.Now()
	verification, err := b.verifyWorkspaceEnvironment(ctx, binary, owner, artifact, local, directory)
	if err != nil {
		return "", "", err
	}
	log.Printf("workspace verification image=%s build_key=%s seconds=%.3f", image, artifact.BuildKey, time.Since(verificationStarted).Seconds())
	proof := ArtifactEvidence{SchemaVersion: CapabilityEvidenceVersion, Kind: ArtifactWorkspaceEnvironment, Workspace: verification, LocalImage: local, Image: image, BuildKey: artifact.BuildKey, Platform: artifact.Platform, BaseImage: artifact.BaseImage, BuildInputDigest: artifact.BuildInputDigest, BuildContract: resolution.BuildContract, EnvironmentFingerprint: resolution.EnvironmentFingerprint}
	for _, selection := range resolution.Tools {
		if selection.ID == "codex" {
			probeError := CapabilityResult{Status: CapabilityProbeError, ReasonCode: "probe_pending"}
			proof.Codex = &CodexCapabilityReport{ManagedExec: probeError, PlainTUI: probeError, AppServer: probeError, Observer: probeError, AuthOwner: probeError}
			proof.ProbeProfile = CodexProbeProfileV3
			break
		}
	}
	encoded, err := json.Marshal(proof)
	if err != nil {
		return "", "", err
	}
	if proof.Codex != nil {
		probeArtifact := artifact
		probeArtifact.Image = image
		probeArtifact.LocalImage = local
		probeArtifact.Evidence = string(encoded)
		probeArtifact.CapabilityRetryClaimant = artifact.Claimant
		probeArtifact.CapabilityRetryGeneration = artifact.Generation
		returnImageEvidence, probeErr := b.ReprobeCapabilities(ctx, probeArtifact)
		if probeErr != nil {
			return "", "", probeErr
		}
		return image, returnImageEvidence, nil
	}
	return image, string(encoded), err
}

func (b BuildxBuilder) verifyWorkspaceEnvironment(ctx context.Context, binary, owner string, artifact Artifact, local artifact.LocalImage, directory string) (*WorkspaceVerification, error) {
	timeout := workspaceVerificationTimeout
	if b.workspaceVerificationTimeout > 0 {
		timeout = b.workspaceVerificationTimeout
	}
	verifyCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := reportBuildProgress(ctx, "workspace_verification"); err != nil {
		return nil, err
	}
	b.DockerBinary = binary
	engine, err := b.inspectArtifactEngine(verifyCtx, local)
	if err != nil {
		return nil, err
	}
	limits, err := engine.preparationDockerArgs()
	if err != nil {
		return nil, err
	}
	image := local.ImageID
	name := smokeContainerName(artifact)
	cidFile := filepath.Join(directory, "smoke-container.id")
	args := append([]string{"run"}, limits...)
	args = append(args, "--init", "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges=true", "--security-opt", "writable-cgroups=true", "--cap-add", "SETUID", "--cap-add", "SETGID", "--cap-add", "KILL",
		"--tmpfs", "/tmp:rw,noexec,nosuid,size=256m", "--tmpfs", "/workspace/repo:rw,exec,nosuid,uid=1000,gid=1000,mode=0755,size=32m", "--tmpfs", "/workspace/.pandbox-tmp:rw,exec,nosuid,uid=1000,gid=1000,mode=0700,size=256m", "--tmpfs", "/home/sandbox/.cache:rw,nosuid,uid=1000,gid=1000,mode=0700,size=512m", "--tmpfs", "/home/sandbox/go:rw,nosuid,uid=1000,gid=1000,mode=0700,size=64m", "--tmpfs", "/home/sandbox/.npm:rw,nosuid,uid=1000,gid=1000,mode=0700,size=32m", "--tmpfs", "/home/sandbox/.config:rw,nosuid,uid=1000,gid=1000,mode=0755,size=16m", "--tmpfs", "/home/sandbox/.codex:rw,nosuid,uid=1000,gid=1000,mode=0700,size=16m", "--tmpfs", "/var/lib/pandbox-runtime:rw,nosuid,noexec,mode=0700,size=16m",
		"--name", name, "--cidfile", cidFile, "--label", "io.pandbox.tool-smoke=true", "--label", "io.pandbox.tool-owner="+owner, "--label", "io.pandbox.tool-build-key="+artifact.BuildKey, "--label", "io.pandbox.tool-attempt="+buildAttemptIdentity(artifact), "--label", "io.pandbox.tool-claimant="+artifact.Claimant, "--label", fmt.Sprintf("io.pandbox.tool-generation=%d", artifact.Generation))
	requested := workspaceChecks(artifact.Environment)
	checks, _ := json.Marshal(requested)
	nonce := newWorkspaceProbeNonce()
	args = append(args, "--env", workspaceProbeNonceEnv+"="+nonce)
	args = appendDockerLabels(args, b.ImageLabels, "--platform", artifact.Platform, "--user", "0:0")
	args = appendObservedPreparationCommand(args, image, nonce, preparationlimits.ObserveCPUCommand, "/usr/local/bin/node", "/opt/pandbox/runtime/process-profile-exec.mjs", string(checks))
	started := time.Now()
	output, runErr := runOwnedCommand(verifyCtx, exec.Command(binary, args...))
	elapsed := time.Since(started)
	before, after, sampled := preparationlimits.ReadCPUEvidence(string(output), nonce)
	logPreparationCPU(ctx, artifact, buildAttemptIdentity(artifact), "workspace_verification", elapsed, before, after, 1, sampled)
	run := endWorkspaceRun(ctx, verifyCtx, runErr, output, requested, nonce)
	var limitErr error
	if runErr != nil {
		events := observePreparationFailure(ctx, binary, cidFile, owner, artifact, output, nonce)
		limitErr = preparationFailure("workspace_verification", events, runErr)
	}
	removed, cleanupErr := cleanupSmokeContainer(binary, cidFile, owner, artifact)
	// A docker run that failed itself may not have created the container:
	// none left to remove is then the confirmed state, not a cleanup failure.
	if cleanupErr == nil && !removed && !run.dockerFailedItself() {
		cleanupErr = errors.New("workspace verification container was not removed")
	}
	if cleanupErr != nil {
		return nil, &ClassifiedError{Class: FailureInfrastructure, Code: "workspace_cleanup_failed", Stage: "workspace_verification", Message: "Workspace verification cleanup could not be confirmed", Err: cleanupErr}
	}
	if limitErr != nil {
		return nil, limitErr
	}
	var proof WorkspaceVerification
	found, proofState := false, "missing"
	for _, line := range strings.Split(string(output), "\n") {
		if strings.HasPrefix(line, "PANDBOX_WORKSPACE_VERIFICATION=") {
			found = json.Unmarshal([]byte(strings.TrimPrefix(line, "PANDBOX_WORKSPACE_VERIFICATION=")), &proof) == nil
			proofState = "invalid"
			if found {
				proofState = "present"
			}
		}
	}
	if found {
		for _, check := range proof.Checks {
			if check.Status != "verified" {
				if run.verify != nil {
					return nil, run.verify
				}
				return nil, workspaceCheckFailure(check)
			}
		}
	}
	if runErr != nil || !found {
		return nil, workspaceProbeFailure(diagnoseWorkspaceProbe(run, proofState), elapsed, output, run)
	}
	proof.Image = image
	proof.Platform = artifact.Platform
	if err := validateWorkspaceVerification(artifact, image, &proof); err != nil {
		return nil, &ClassifiedError{Class: FailureIntegrity, Code: "workspace_evidence_invalid", Stage: "workspace_verification", Message: "Workspace verification evidence is incomplete", Err: err}
	}
	return &proof, nil
}

func workspaceGoPrerequisites(a Artifact) string {
	if a.Environment != nil {
		for _, tool := range a.Environment.Tools {
			if tool.ID == "go" {
				return "1"
			}
		}
	}
	return "0"
}

func writeWorkspaceContext(directory, installer string, input MiseFrozenInput, resolution *environment.Resolution, installationJSON []byte) error {
	miseBytes, err := os.ReadFile("/usr/local/bin/mise")
	if err != nil {
		return fmt.Errorf("read pinned mise installer: %w", err)
	}
	actual := sha256Hex(miseBytes)
	if !strings.HasSuffix(installer, actual) {
		return &ClassifiedError{Class: FailureIntegrity, Code: "mise_binary_mismatch", Stage: "build_preflight", Message: "The pinned mise binary checksum changed"}
	}
	packageJSON, packageLock := input.BrowserPackage, input.BrowserLock
	if len(packageJSON) == 0 {
		packageJSON = []byte(`{"name":"pandbox-browser","version":"1.0.0","private":true}`)
	}
	if len(packageLock) == 0 {
		packageLock = []byte(`{"name":"pandbox-browser","lockfileVersion":3,"packages":{}}`)
	}
	if err := os.Mkdir(filepath.Join(directory, "browser"), 0o700); err != nil {
		return err
	}
	lockDirectory := filepath.Join(directory, ".mise", "locks")
	if err := os.MkdirAll(lockDirectory, 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(lockDirectory, ".keep"), nil, 0o600); err != nil {
		return err
	}
	for name, contents := range input.DependencyLocks {
		location := filepath.Join(directory, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(location), 0o700); err != nil {
			return err
		}
		if err := os.WriteFile(location, contents, 0o600); err != nil {
			return err
		}
	}
	checksJSON, _ := json.Marshal(workspaceChecks(resolution))
	for name, contents := range map[string][]byte{"workspace-installation-inputs.json": installationJSON, "workspace-installation.mjs": workspaceInstallation, "workspace-checks.json": checksJSON, "workspace-verify.mjs": workspaceVerify, "Dockerfile": []byte(workspaceEnvironmentDockerfile), "mise": miseBytes, "mise.toml": input.Config, "mise.lock": input.Lock, "browser/package.json": packageJSON, "browser/package-lock.json": packageLock} {
		if err := os.WriteFile(filepath.Join(directory, name), contents, 0o600); err != nil {
			return err
		}
	}
	return nil
}
