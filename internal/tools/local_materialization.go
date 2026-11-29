package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/koltsovdev/pandbox/internal/diagnostics"
	"github.com/koltsovdev/pandbox/internal/preparationlimits"
)

type localEngineInspector interface {
	engineIdentity(context.Context) (artifact.LocalImage, error)
}
type artifactMaterializationRepository interface {
	SaveArtifactMaterialization(context.Context, Artifact, *MaterializationAttempt) (bool, error)
}
type materializationSinkKey struct{}
type materializationSink func(*MaterializationAttempt) error

func recordMaterialization(ctx context.Context, a *MaterializationAttempt) error {
	if sink, ok := ctx.Value(materializationSinkKey{}).(materializationSink); ok {
		return sink(a)
	}
	return nil
}

type localEngineDetails struct {
	artifact.LocalImage
	Containerd    bool
	CPUs          int
	CgroupVersion string
	SwapLimit     bool
}

func (b BuildxBuilder) engineIdentity(ctx context.Context) (artifact.LocalImage, error) {
	info, err := b.inspectLocalEngine(ctx)
	return info.LocalImage, err
}

func (b BuildxBuilder) inspectLocalEngine(ctx context.Context) (localEngineDetails, error) {
	out, err := runOwnedInspection(ctx, exec.Command(first(b.DockerBinary, "docker"), "info", "--format", "{{json .}}"))
	if err != nil {
		return localEngineDetails{}, classifyArtifactExecution(err, out, "engine_inspect", ctx.Err())
	}
	var info struct {
		ID, OSType, Architecture, CgroupVersion string
		SwapLimit                               bool
		DriverStatus                            [][]string
		NCPU                                    int
	}
	if json.Unmarshal(out, &info) != nil || info.ID == "" {
		return localEngineDetails{}, &ClassifiedError{Class: FailureConfiguration, Code: "engine_identity_missing", Stage: "engine_inspect", Message: "Docker did not report its Engine identity."}
	}
	arch := info.Architecture
	if arch == "x86_64" {
		arch = "amd64"
	}
	if arch == "aarch64" {
		arch = "arm64"
	}
	if b.EngineID != "" && b.EngineID != info.ID {
		return localEngineDetails{}, &ClassifiedError{Class: FailureConfiguration, Code: "artifact_engine_mismatch", Stage: "engine_inspect", Message: "The worker is connected to another Docker Engine."}
	}
	details := localEngineDetails{
		LocalImage:    artifact.LocalImage{EngineID: info.ID, Platform: info.OSType + "/" + arch},
		CPUs:          info.NCPU,
		CgroupVersion: info.CgroupVersion,
		SwapLimit:     info.SwapLimit,
	}
	for _, status := range info.DriverStatus {
		if len(status) == 2 && status[0] == "driver-type" && status[1] == "io.containerd.snapshotter.v1" {
			details.Containerd = true
		}
	}
	return details, nil
}

// InspectLocalImage never imports an image. A missing frozen image is reported
// as artifact_image_missing; verification then records the release, and the
// artifact is prepared again when a root asks for it.
func (b BuildxBuilder) InspectLocalImage(ctx context.Context, local artifact.LocalImage) error {
	_, err := b.inspectVerifiedLocalImage(ctx, local, nil)
	return err
}

func (b BuildxBuilder) inspectVerifiedLocalImage(ctx context.Context, local artifact.LocalImage, attempt *MaterializationAttempt) (localEngineDetails, error) {
	if err := local.Validate(); err != nil {
		return localEngineDetails{}, &ClassifiedError{Class: FailureConfiguration, Code: "artifact_identity_invalid", Stage: "local_image_verification", Message: "The local artifact binding is invalid.", Err: err}
	}
	engine, err := b.inspectArtifactEngine(ctx, local)
	if err != nil {
		return localEngineDetails{}, err
	}
	image, missing, err := b.inspectArtifactImage(ctx, local.ImageID)
	if err != nil {
		return localEngineDetails{}, err
	}
	if !missing {
		if image.ImageID != local.ImageID || image.Platform != local.Platform {
			return localEngineDetails{}, &ClassifiedError{Class: FailureIntegrity, Code: "artifact_identity_mismatch", Stage: "local_image_verification", Message: "The loaded image does not match its frozen identity."}
		}
		return engine, nil
	}
	if err := b.verifyAbsentArtifactAliases(ctx, local, attempt); err != nil {
		return localEngineDetails{}, err
	}
	// Recheck the Engine after the negative reads. A context switch or an
	// interrupted lookup cannot prove absence on the frozen Engine.
	if _, err := b.inspectArtifactEngine(ctx, local); err != nil {
		return localEngineDetails{}, err
	}
	if err := ctx.Err(); err != nil {
		return localEngineDetails{}, err
	}
	return localEngineDetails{}, &ClassifiedError{Class: FailureConfiguration, Code: "artifact_image_missing", Stage: "local_image_verification", Message: "The prepared image is missing. Prepare the profile again."}
}

func (b BuildxBuilder) verifyAbsentArtifactAliases(ctx context.Context, local artifact.LocalImage, attempt *MaterializationAttempt) error {
	if attempt == nil {
		return nil
	}
	ambiguous := &ClassifiedError{Class: FailureInfrastructure, Code: "artifact_image_lookup_ambiguous", Stage: "local_image_verification", Message: "The Engine could not confirm absence of the prepared image and its saved references."}
	if attempt.EngineID != local.EngineID || !immutableDependencyID.MatchString("sha256:"+attempt.ID) ||
		attempt.Locator != "pandbox-artifact:"+attempt.ID || attempt.Candidate != nil && *attempt.Candidate != local {
		return ambiguous
	}
	aliases := []string{attempt.Locator}
	if output := attempt.Output; output != nil {
		if !localInputRepository.MatchString(output.Repository) || !immutableDependencyID.MatchString(output.Metadata.ManifestDigest) {
			return ambiguous
		}
		aliases = append(aliases, output.Repository+"@"+output.Metadata.ManifestDigest)
	}
	for _, alias := range aliases {
		_, missing, err := b.inspectArtifactImage(ctx, alias)
		if err != nil {
			return err
		}
		if !missing {
			// A surviving alias can name the same image even when a lookup
			// by ID fails. A changed locator is also an uncertain outcome.
			return ambiguous
		}
	}
	return nil
}

func (b BuildxBuilder) inspectArtifactImage(ctx context.Context, ref string) (artifact.LocalImage, bool, error) {
	stdout, stderr := &machineOutput{}, &machineOutput{}
	err := runOwnedCommandStreams(ctx, exec.Command(first(b.DockerBinary, "docker"), "image", "inspect", "--format", "{{json .}}", ref), stdout, stderr)
	if ctx.Err() != nil {
		return artifact.LocalImage{}, false, ctx.Err()
	}
	if stdout.overflow || stderr.overflow {
		return artifact.LocalImage{}, false, errors.New("image inspection output exceeds its limit")
	}
	if err != nil {
		var exit *exec.ExitError
		message := strings.TrimSpace(string(stderr.data))
		if errors.As(err, &exit) && exit.ExitCode() == 1 && len(strings.TrimSpace(string(stdout.data))) == 0 &&
			(strings.EqualFold(message, "Error: No such image: "+ref) ||
				strings.EqualFold(message, "Error response from daemon: No such image: "+ref)) {
			return artifact.LocalImage{}, true, nil
		}
		return artifact.LocalImage{}, false, classifyArtifactExecution(err, stderr.data, "local_image_verification", ctx.Err())
	}
	var image struct{ Id, Os, Architecture string }
	if json.Unmarshal(stdout.data, &image) != nil || !immutableDependencyID.MatchString(image.Id) {
		return artifact.LocalImage{}, false, errors.New("the Engine returned an invalid local image identity")
	}
	return artifact.LocalImage{ImageID: image.Id, Platform: image.Os + "/" + image.Architecture}, false, nil
}

func artifactImageMissing(err error) bool {
	var failure *ClassifiedError
	return errors.As(err, &failure) && failure.Code == "artifact_image_missing" && failure.Stage == "local_image_verification"
}

func (b BuildxBuilder) inspectArtifactEngine(ctx context.Context, local artifact.LocalImage) (localEngineDetails, error) {
	engine, err := b.inspectLocalEngine(ctx)
	if err != nil {
		return localEngineDetails{}, err
	}
	if engine.EngineID != local.EngineID || engine.Platform != local.Platform {
		return localEngineDetails{}, &ClassifiedError{Class: FailureConfiguration, Code: "artifact_engine_mismatch", Stage: "local_image_verification", Message: "The artifact belongs to another Engine or platform."}
	}
	return engine, nil
}

func (e localEngineDetails) preparationDockerArgs() ([]string, error) {
	nanoCPUs, err := preparationlimits.NanoCPUs(e.CPUs)
	if err != nil {
		return nil, &ClassifiedError{Class: FailureInfrastructure, Code: "engine_cpu_capacity_unavailable", Stage: "engine_inspect", Message: "Could not determine the preparation CPU limit.", Err: err}
	}
	return preparationlimits.DockerArgs(nanoCPUs), nil
}

const invalidArtifactInspectionMessage = "Docker returned an invalid inspection result for the local image."

func (b BuildxBuilder) inspectAttempt(ctx context.Context, a Artifact, attempt *MaterializationAttempt) (artifact.LocalImage, error) {
	return b.inspectAttemptReference(ctx, a, attempt, attempt.Locator)
}

func (b BuildxBuilder) inspectAttemptReference(ctx context.Context, a Artifact, attempt *MaterializationAttempt, reference string) (artifact.LocalImage, error) {
	out, err := runOwnedInspection(ctx, exec.Command(b.buildxCLI(), "image", "inspect", "--format", "{{json .}}", reference))
	if err != nil {
		return artifact.LocalImage{}, classifyArtifactExecution(err, out, "materializing", ctx.Err())
	}
	var image struct {
		Id, Os, Architecture string
		Config               struct{ Labels map[string]string }
	}
	if json.Unmarshal(out, &image) != nil {
		return artifact.LocalImage{}, &ClassifiedError{Class: FailureBuild, Code: "artifact_inspect_invalid", Stage: "materializing", Message: invalidArtifactInspectionMessage}
	}
	local := artifact.LocalImage{EngineID: attempt.EngineID, ImageID: image.Id, Platform: image.Os + "/" + image.Architecture}
	labels := image.Config.Labels
	if local.Validate() != nil || local.Platform != a.Platform || labels["io.pandbox.artifact-owner"] != b.OwnerScope || labels["io.pandbox.artifact-attempt"] != attempt.ID || labels["io.pandbox.artifact-build-key"] != a.BuildKey || labels["io.pandbox.artifact-input"] != a.BuildInputDigest {
		return local, &ClassifiedError{Class: FailureIntegrity, Code: "artifact_ownership_mismatch", Stage: "materializing", Message: "Loaded image ownership or frozen inputs do not match the attempt."}
	}
	if attempt.Candidate != nil && *attempt.Candidate != local {
		return local, &ClassifiedError{Class: FailureIntegrity, Code: "artifact_candidate_mismatch", Stage: "materializing", Message: "The attempt alias no longer matches its saved candidate."}
	}
	return local, nil
}

// materializeLocal is the single exporter/result boundary used by both recipes.
// Freeze the Engine's inspected ID, never derive it from a registry reference.
// The containerd store identifies images by their target descriptor; the classic
// store identifies them by config digest. Exporter metadata proves each explicitly.
func (b BuildxBuilder) materializeLocal(ctx context.Context, recipe LocalMaterializationRecipe) (artifact.LocalImage, error) {
	a, directory, recipeArgs := recipe.Artifact, recipe.Directory, recipe.Arguments
	markMaterializerStep(ctx, probeEngine)
	engine, err := b.inspectLocalEngine(ctx)
	if err != nil {
		return artifact.LocalImage{}, err
	}
	if engine.Platform != a.Platform {
		return artifact.LocalImage{}, &ClassifiedError{Class: FailureConfiguration, Code: "artifact_platform_mismatch", Stage: "build_preflight", Message: "Artifact builds require the selected native Engine platform."}
	}
	attempt := a.Attempt
	if attempt == nil {
		attempt = &MaterializationAttempt{ID: buildAttemptIdentity(a), EngineID: engine.EngineID, Generation: a.Generation, Claimant: a.Claimant}
		attempt.Locator = "pandbox-artifact:" + attempt.ID
	}
	if attempt.EngineID != engine.EngineID {
		return artifact.LocalImage{}, errors.New("materialization attempt belongs to another Engine")
	}
	if attempt.Dispatched {
		if attempt.Output != nil {
			if err := b.importLocalOutput(ctx, a, attempt); err != nil {
				return artifact.LocalImage{}, err
			}
		}
		local, inspectErr := b.inspectAttempt(ctx, a, attempt)
		if inspectErr != nil {
			var failure *ClassifiedError
			if errors.As(inspectErr, &failure) && (failure.Class == FailureIntegrity || failure.Class == FailureConfiguration) {
				return artifact.LocalImage{}, inspectErr
			}
			drained, recoveryErr := b.drainMissingManagedOutput(ctx, a, attempt)
			return artifact.LocalImage{}, &materializationPending{drained: drained, cause: errors.Join(inspectErr, recoveryErr)}
		}
		if attempt.Output != nil {
			data, _ := json.Marshal(attempt.Output.Metadata)
			if err := b.verifyLocalExporterMetadata(ctx, local, data); err != nil {
				return artifact.LocalImage{}, err
			}
		}
		attempt.Candidate = &local
		if err := recordMaterialization(ctx, attempt); err != nil {
			return artifact.LocalImage{}, err
		}
		if err := b.cleanupAttemptAliases(ctx, a, attempt); err != nil {
			return artifact.LocalImage{}, err
		}
		if err := b.cleanupLocalOutputAlias(ctx, attempt); err != nil {
			return artifact.LocalImage{}, err
		}
		if b.ManagedBuilder && attempt.Output == nil {
			if err := b.cleanupManagedOutput(ctx, a, attempt); err != nil {
				return artifact.LocalImage{}, err
			}
		}
		return local, nil
	}
	markMaterializerStep(ctx, probeBinding)
	binding, err := b.localInputTransport()
	if err != nil {
		return artifact.LocalImage{}, err
	}
	var builder, managedID string
	var managed managedBuilder
	var managedContainer *managedBuilderContainer
	var exporter string
	var exporterArgs []string
	if b.ManagedBuilder && binding == nil {
		m, current, unlock, err := b.lockManagedSolve(ctx)
		if err != nil {
			return artifact.LocalImage{}, err
		}
		defer unlock()
		builder, managedID, managed, managedContainer = m.name, current.ID, m, current
		exporter = "docker"
		exporterArgs, err = b.managedBuildArguments()
		if err != nil {
			return artifact.LocalImage{}, err
		}
	} else {
		builder, _, err = b.selectedLocalBuilder(ctx)
		if err != nil {
			return artifact.LocalImage{}, err
		}
		exporterArgs, exporter, err = b.localBuildArguments(ctx, engine)
		if err != nil {
			return artifact.LocalImage{}, err
		}
	}
	args := []string{"buildx", "build", "--builder", builder}
	if managedID != "" && len(recipe.Inputs) > 0 {
		spool, err := managed.newSpool()
		if err != nil {
			return artifact.LocalImage{}, err
		}
		defer os.RemoveAll(spool)
		contextArgs := make([]string, 0, 2*len(recipe.Inputs))
		for _, ref := range recipe.Inputs {
			argument, err := b.localOCIContext(ctx, spool, ref, recipe.InputIDs[ref], engine.Platform)
			if err != nil {
				return artifact.LocalImage{}, err
			}
			contextArgs = append(contextArgs, "--build-context", argument)
		}
		if recipe.observeOCIInputs != nil {
			recipe.observeOCIInputs(contextArgs)
		}
		args = append(args, contextArgs...)
	} else if binding != nil {
		contextArgs, err := b.LocalBuildContextArguments(ctx, recipe.Inputs...)
		if err != nil {
			return artifact.LocalImage{}, err
		}
		args = append([]string{"buildx", "build"}, contextArgs...)
	}
	attempt.Dispatched = true
	attempt.BuilderContainerID = managedID
	// A lost persistence reply cannot authorize dispatch: the sink resolves its
	// exact read-back or returns an error, preserving the same durable locator.
	if err := recordMaterialization(ctx, attempt); err != nil {
		return artifact.LocalImage{}, err
	}
	metadata := filepath.Join(directory, "local-image-metadata.json")
	tag := attempt.Locator
	if managedID != "" {
		// Older workers also recover through Locator. The Engine must never
		// expose an unchecked managed export under that recovery identity.
		tag = managedOutputAlias(attempt)
	}
	if binding != nil {
		if err := b.verifyCleanupAttempt(ctx, a, attempt); err != nil {
			return artifact.LocalImage{}, err
		}
		tag = binding.Repository + ":" + attempt.ID
	}
	args = append(args, "--provenance=false", "--metadata-file", metadata, "-t", tag)
	args = append(args, exporterArgs...)
	args = append(args, recipeArgs...)
	args = appendDockerLabels(args, b.ImageLabels)
	for key, value := range map[string]string{"io.pandbox.artifact-owner": b.OwnerScope, "io.pandbox.artifact-attempt": attempt.ID, "io.pandbox.artifact-build-key": a.BuildKey, "io.pandbox.artifact-input": a.BuildInputDigest} {
		args = append(args, "--label", key+"="+value)
	}
	args = append(args, directory)
	markMaterializerStep(ctx, probeCanary)
	started := time.Now()
	sampler, solveCtx := beginBuilderCPU(ctx, managedContainer)
	output, err := runBuildx(solveCtx, first(b.DockerBinary, "docker"), args)
	elapsed := time.Since(started)
	var confirmed *managedBuilderContainer
	if sampler != nil {
		sampler.mark(cpuLast)
		defer func() { go sampler.report(a, attempt.ID, elapsed, confirmed) }()
	}
	if err != nil {
		if completedBuildxSolveFailure(ctx, output, err) {
			attempt.Finished = true
			if saveErr := recordMaterialization(ctx, attempt); saveErr != nil {
				return artifact.LocalImage{}, errors.Join(err, saveErr)
			}
		}
		return artifact.LocalImage{}, err
	}
	attempt.Finished = true
	// Only the container verified before dispatch can authorize promotion of
	// this managed export into the canonical recovery locator.
	markMaterializerStep(ctx, probeBinding)
	var verifyErr error
	if managedID != "" {
		_, confirmed, verifyErr = b.currentManagedBuilder(ctx)
		if verifyErr == nil && confirmed.ID != managedID {
			verifyErr = errors.New("exact managed builder container changed")
		}
	} else {
		_, _, verifyErr = b.selectedLocalBuilder(ctx)
	}
	if verifyErr != nil {
		class := FailureInfrastructure
		if managedID != "" {
			class = FailureIntegrity
		}
		failure := &ClassifiedError{Class: class, Code: "local_builder_identity_changed", Stage: "materializing", Message: "The verified builder changed during materialization.", Err: verifyErr}
		if saveErr := recordMaterialization(ctx, attempt); saveErr != nil {
			return artifact.LocalImage{}, errors.Join(failure, saveErr)
		}
		return artifact.LocalImage{}, failure
	}
	markMaterializerStep(ctx, probeExporter)
	data, err := os.ReadFile(metadata)
	if err != nil {
		return artifact.LocalImage{}, fmt.Errorf("read local exporter metadata: %w", err)
	}
	if binding != nil {
		output, err := newMaterializationOutput(binding.Repository, data)
		if err != nil {
			return artifact.LocalImage{}, err
		}
		attempt.Output = output
		if err := recordMaterialization(ctx, attempt); err != nil {
			return artifact.LocalImage{}, err
		}
		markMaterializerStep(ctx, probeImport)
		if err := b.importLocalOutput(ctx, a, attempt); err != nil {
			return artifact.LocalImage{}, err
		}
	}
	markMaterializerStep(ctx, probeInspect)
	inspectAt := attempt.Locator
	if managedID != "" {
		inspectAt = tag
	}
	local, err := b.inspectAttemptReference(ctx, a, attempt, inspectAt)
	if err != nil {
		return local, err
	}
	markMaterializerStep(ctx, probeExporter)
	if err := b.verifyLocalExporterMetadata(ctx, local, data); err != nil {
		return local, err
	}
	if managedID != "" {
		if err := b.publishManagedOutput(ctx, a, attempt, local); err != nil {
			return artifact.LocalImage{}, err
		}
	}
	attempt.Candidate = &local
	if err := recordMaterialization(ctx, attempt); err != nil {
		return local, err
	}
	if err := reportBuildProgress(ctx, "verifying"); err != nil {
		return local, err
	}
	markMaterializerStep(ctx, probeVerify)
	if err := b.InspectLocalImage(ctx, local); err != nil {
		return local, err
	}
	markMaterializerStep(ctx, probeCleanup)
	if err := b.cleanupLocalOutputAlias(ctx, attempt); err != nil {
		return local, err
	}
	log.Printf("local materialization exporter=%s build_seconds=%.3f image=%s", exporter, time.Since(started).Seconds(), local.ImageID)
	return local, nil
}

// A terminal Solve response and a normal client exit prove completion even
// when the cause is retryable. A disconnected client or canceled RPC does not
// establish that Engine-side work stopped, regardless of the retry class.
func completedBuildxSolveFailure(ctx context.Context, output []byte, err error) bool {
	var exit *exec.ExitError
	if ctx.Err() != nil || !errors.As(err, &exit) || exit.ExitCode() != 1 {
		return false
	}
	message := strings.ToLower(string(output))
	result := strings.LastIndex(message, "failed to solve:")
	if result < 0 {
		return false
	}
	// Inspect the final Solve error, not recipe output that may contain similar
	// words. An EOF/timeout of an HTTP source is a completed dependency failure;
	// an EOF/timeout of the Solve RPC itself leaves its outcome unknown.
	message = strings.TrimSpace(message[result+len("failed to solve:"):])
	for _, unknown := range []string{"unexpected eof", "eof", "context canceled", "context cancelled", "context deadline exceeded"} {
		if strings.HasPrefix(message, unknown) {
			return false
		}
	}
	for _, unknown := range []string{"rpc error: code = unavailable", "rpc error: code = canceled", "rpc error: code = deadlineexceeded", "error reading from server", "error reading server preface", "failed to receive status", "transport is closing", "cannot connect to the docker daemon"} {
		if strings.Contains(message, unknown) {
			return false
		}
	}
	return true
}

type localImageDescriptor struct {
	Digest      string            `json:"digest"`
	MediaType   string            `json:"mediaType"`
	Annotations map[string]string `json:"annotations"`
}

type localExporterMetadata struct {
	ConfigDigest   string                `json:"containerimage.config.digest"`
	ManifestDigest string                `json:"containerimage.digest"`
	Descriptor     *localImageDescriptor `json:"containerimage.descriptor"`
}

func localExporterIdentityError() error {
	return &ClassifiedError{Class: FailureIntegrity, Code: "artifact_exporter_identity_mismatch", Stage: "materializing", Message: "The local Engine image does not match the exporter's config or target descriptor."}
}

func validateLocalExporterMetadata(local artifact.LocalImage, data []byte, observed *localImageDescriptor) error {
	var result localExporterMetadata
	if local.Validate() != nil || json.Unmarshal(data, &result) != nil {
		return localExporterIdentityError()
	}
	// Some Engine image exporters return only the manifest descriptor. A
	// config digest is mandatory for classic-store proof, but is neither the
	// local identity nor a required metadata field for descriptor-store proof.
	if result.ConfigDigest != "" {
		config := local
		config.ImageID = result.ConfigDigest
		if config.Validate() != nil {
			return localExporterIdentityError()
		}
		if local.ImageID == result.ConfigDigest {
			return nil
		}
	}
	// A manifest-shaped value alone never authorizes a local binding. Require
	// the actual Engine descriptor and the exporter's descriptor to agree.
	if observed == nil || result.Descriptor == nil || observed.Digest != local.ImageID || result.ManifestDigest != local.ImageID || result.Descriptor.Digest != local.ImageID || observed.MediaType != result.Descriptor.MediaType {
		return localExporterIdentityError()
	}
	switch observed.MediaType {
	case "application/vnd.oci.image.manifest.v1+json", "application/vnd.docker.distribution.manifest.v2+json":
	default:
		return localExporterIdentityError()
	}
	for _, descriptor := range []*localImageDescriptor{observed, result.Descriptor} {
		if digest := descriptor.Annotations["config.digest"]; result.ConfigDigest != "" && digest != "" && digest != result.ConfigDigest {
			return localExporterIdentityError()
		}
	}
	return nil
}

func (b BuildxBuilder) verifyLocalExporterMetadata(ctx context.Context, local artifact.LocalImage, data []byte) error {
	var result localExporterMetadata
	if json.Unmarshal(data, &result) != nil {
		return localExporterIdentityError()
	}
	if local.ImageID == result.ConfigDigest {
		return validateLocalExporterMetadata(local, data, nil)
	}
	out, err := runOwnedInspection(ctx, exec.Command(first(b.DockerBinary, "docker"), "image", "inspect", "--format", "{{json .}}", local.ImageID))
	if err != nil {
		return classifyArtifactExecution(err, out, "materializing", ctx.Err())
	}
	var image struct {
		Id         string
		Descriptor *localImageDescriptor
	}
	if json.Unmarshal(out, &image) != nil || image.Id != local.ImageID {
		return localExporterIdentityError()
	}
	if err := validateLocalExporterMetadata(local, data, image.Descriptor); err != nil {
		// Only validated digests and known media types are diagnostic data. Never
		// expose arbitrary exporter metadata, annotations, config or credentials.
		return &ClassifiedError{Class: FailureIntegrity, Code: "artifact_exporter_identity_mismatch", Stage: "materializing", Message: fmt.Sprintf("Local exporter identity mismatch: engine=%s config=%s exporter=%s engine_descriptor=%s exporter_descriptor=%s.", safeLocalDigest(local.ImageID), safeLocalDigest(result.ConfigDigest), safeLocalDigest(result.ManifestDigest), safeLocalDescriptor(image.Descriptor), safeLocalDescriptor(result.Descriptor))}
	}
	return nil
}

func (w *Worker) verifyRequestedArtifact(ctx context.Context) (handled bool, resultErr error) {
	operation := w.artifactOperation("verification_claim", Artifact{})
	defer func() { resultErr = operation.complete(ctx, resultErr) }()
	repo, ok := w.repository.(interface {
		ArtifactVerificationCandidate(context.Context) (Artifact, bool, error)
		FinishArtifactVerification(context.Context, Artifact, *Failure) (bool, error)
	})
	if !ok {
		return false, nil
	}
	verifier, ok := w.builder.(ArtifactVerifier)
	if !ok {
		return false, nil
	}
	timeout := min(w.config.BuildTimeout, ArtifactVerificationTimeout)
	attemptCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	a, found, err := repo.ArtifactVerificationCandidate(attemptCtx)
	if err != nil || !found {
		return found, err
	}
	if err := w.preparationStage(ctx, a, "verification", "verifying"); err != nil {
		return true, err
	}
	operation = w.artifactOperation("verification_inspect", a)
	var failure *Failure
	var verificationErr error
	if a.VerificationAttempts > ArtifactMaxAttempts {
		// A crashed last attempt consumed its durable reservation. Close the
		// cycle without starting another Docker operation.
		verificationErr = &ClassifiedError{Class: FailureInfrastructure, Code: "artifact_verification_retry_exhausted", Stage: "local_image_verification", Message: "The saved image could not be verified within its retry budget. Restore Docker access and retry preparation."}
	} else {
		verificationErr = verifier.VerifyArtifact(attemptCtx, a)
		if attemptCtx.Err() != nil {
			verificationErr = attemptCtx.Err()
		}
	}
	if verificationErr != nil {
		err := verificationErr
		f := classifyFailure(err, "local_image_verification", a)
		f.OccurredAt = w.now().UTC()
		failure = &f
	}
	// Persist a timed-out attempt with a separate bounded write, while still
	// propagating worker shutdown. An expired inspect context cannot save it.
	finishCtx, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	applied, err := repo.FinishArtifactVerification(finishCtx, a, failure)
	if applied && err == nil && artifactImageMissing(verificationErr) {
		slog.InfoContext(ctx, "Prepared image confirmed missing", "event", "artifact_image_unavailable",
			"reason_code", "artifact_image_missing", "artifact_key", diagnostics.ID(a.BuildKey),
			"artifact_generation", a.Generation, "artifact_kind", diagnostics.ID(first(a.Kind, "tool")),
			"tool", diagnostics.ID(a.Tool), "version", diagnostics.ID(a.Version),
			"engine_id", diagnostics.ID(a.LocalImage.EngineID), "image_id", diagnostics.ID(a.LocalImage.ImageID))
	}
	return true, errors.Join(verificationErr, w.artifactOperation("verification_persist", a).failure(err))
}

// CleanupLocalCanary removes only this installation's unpublished smoke alias.
// It does not force-remove the ID, so other aliases remain intact.
func (b BuildxBuilder) CleanupLocalCanary(ctx context.Context, local artifact.LocalImage) error {
	if err := b.InspectLocalImage(ctx, local); err != nil {
		var failure *ClassifiedError
		if errors.As(err, &failure) && failure.Code == "artifact_image_missing" {
			return nil
		}
		return err
	}
	out, err := runOwnedInspection(ctx, exec.Command(first(b.DockerBinary, "docker"), "image", "inspect", "--format", "{{json .}}", local.ImageID))
	if err != nil {
		class, code, message := dependencyReason(probeInspect, classifyArtifactExecution(err, out, "artifact_cleanup", ctx.Err()))
		return &ClassifiedError{Class: class, Code: code, Stage: "artifact_cleanup", Message: message}
	}
	var image struct {
		RepoTags []string
		Config   struct{ Labels map[string]string }
	}
	if json.Unmarshal(out, &image) != nil || image.Config.Labels["io.pandbox.artifact-owner"] != b.OwnerScope || image.Config.Labels["io.pandbox.artifact-build-key"] != localCanaryBuildKey(b.OwnerScope) {
		return errors.New("local canary cleanup ownership mismatch")
	}
	expected := "pandbox-artifact:" + image.Config.Labels["io.pandbox.artifact-attempt"]
	for _, tag := range image.RepoTags {
		if tag == expected {
			_, err = runOwnedCommand(ctx, exec.Command(first(b.DockerBinary, "docker"), "image", "rm", tag))
			return err
		}
	}
	return nil
}

func (b BuildxBuilder) cleanupUnpublishedAttempt(ctx context.Context, a Artifact) error {
	if a.Attempt == nil {
		return nil
	}
	if a.Status != ArtifactFailed {
		return errors.New("artifact cleanup cannot revoke a published or active candidate")
	}
	attempt := a.Attempt
	unresolved := attemptOutcomeUnresolved(attempt)
	now := time.Now()
	if unresolved && !abandonedAttemptQuiet(a, now) {
		if attempt.HasManagedDrainFence() {
			failure := errors.New(ManagedCleanupDrainUnconfirmed)
			if b.ManagedBuilder {
				drained, _ := b.cleanupDrainedManagedAttempt(ctx, a, attempt)
				if drained {
					return nil
				}
				if a.CleanupAttempts+1 < ArtifactCleanupMaxAttempts {
					// Reuse ordinary backoff without permitting an exhausted
					// attempt to release its slot before the quiet fallback.
					return &CleanupPendingError{Until: now, Err: failure}
				}
			}
			return cleanupNotYetDue(a, failure)
		}
		return cleanupNotYetDue(a, errors.New("interrupted build outcome remains uncertain; late image cleanup is pending"))
	}
	if err := b.verifyCleanupAttempt(ctx, a, attempt); err != nil {
		return err
	}
	if unresolved {
		return b.resolveAbandonedAttempt(ctx, a, attempt)
	}
	output, err := runOwnedInspection(ctx, exec.Command(first(b.DockerBinary, "docker"), "image", "inspect", "--format", "{{json .}}", attempt.Locator))
	if err != nil {
		missing := strings.Contains(strings.ToLower(string(output)), "no such image") || strings.Contains(strings.ToLower(string(output)), "not found")
		if !missing {
			return classifyArtifactExecution(err, output, "artifact_cleanup", ctx.Err())
		}
	} else {
		if _, err := b.inspectAttempt(ctx, a, attempt); err != nil {
			return err
		}
	}
	// An acknowledged failure may happen after Candidate was saved but before
	// normal import-alias cleanup. Retire that exact owned digest as well, while
	// the canonical locator still keeps the confirmed image referenced.
	if cleanupErr := b.cleanupLocalOutputAlias(ctx, attempt); cleanupErr != nil {
		return cleanupErr
	}
	if err == nil {
		if _, err := runOwnedCommand(ctx, exec.Command(first(b.DockerBinary, "docker"), "image", "rm", attempt.Locator)); err != nil {
			return err
		}
	}
	if b.ManagedBuilder {
		if err := b.cleanupManagedOutput(ctx, a, attempt); err != nil {
			return err
		}
	}
	return b.cleanupAttemptAliases(ctx, a, attempt)
}

// abandonedAttemptQuietPeriod exceeds every worker lease and the whole artifact
// cycle budget, so no live worker can still own an attempt this old.
const abandonedAttemptQuietPeriod = ArtifactCycleBudget

// attemptOutcomeUnresolved reports an interrupted Solve or an unconfirmed
// output import: no candidate was ever confirmed for this attempt.
func attemptOutcomeUnresolved(attempt *MaterializationAttempt) bool {
	return attempt.Candidate == nil && (attempt.Output != nil || attempt.Dispatched && !attempt.Finished)
}

// abandonedAttemptQuiet requires a durable failure timestamp older than the
// quiet period. An unknown timestamp never authorizes forced resolution.
func abandonedAttemptQuiet(a Artifact, now time.Time) bool {
	return !a.UpdatedAt.IsZero() && now.Sub(a.UpdatedAt) >= abandonedAttemptQuietPeriod
}

// resolveAbandonedAttempt closes an interrupted attempt of a failed artifact.
// It removes only images that carry this installation's owner scope, the
// artifact build key and the attempt ID, then the verified temporary aliases.
func (b BuildxBuilder) resolveAbandonedAttempt(ctx context.Context, a Artifact, attempt *MaterializationAttempt) error {
	ids, err := b.ownedAttemptImages(ctx, a, attempt)
	if err != nil {
		return err
	}
	binary := first(b.DockerBinary, "docker")
	for _, id := range ids {
		output, removeErr := runOwnedCommand(ctx, exec.Command(binary, "image", "rm", "-f", id))
		if removeErr != nil && !dockerImageMissing(output) {
			return fmt.Errorf("remove abandoned attempt image %s: %w: %s", id, removeErr, boundedCommandOutput(output))
		}
	}
	return b.cleanupAttemptAliases(ctx, a, attempt)
}

// ownedAttemptImages lists only images that carry this installation's owner
// scope, the artifact build key and the attempt ID.
func (b BuildxBuilder) ownedAttemptImages(ctx context.Context, a Artifact, attempt *MaterializationAttempt) ([]string, error) {
	owner := strings.TrimSpace(b.OwnerScope)
	if owner == "" {
		return nil, errors.New("tool build owner scope is required")
	}
	output, err := runOwnedCommand(ctx, exec.Command(first(b.DockerBinary, "docker"), "image", "ls", "--no-trunc", "--quiet",
		"--filter", "label=io.pandbox.artifact-owner="+owner,
		"--filter", "label=io.pandbox.artifact-build-key="+a.BuildKey,
		"--filter", "label=io.pandbox.artifact-attempt="+attempt.ID))
	if err != nil {
		return nil, fmt.Errorf("list abandoned attempt images: %w: %s", err, boundedCommandOutput(output))
	}
	return parseImageIDs(output)
}

// parseImageIDs accepts only immutable image IDs and removes duplicates.
func parseImageIDs(output []byte) ([]string, error) {
	var ids []string
	seen := map[string]bool{}
	for _, id := range strings.Fields(string(output)) {
		if !immutableDependencyID.MatchString(id) {
			return nil, errors.New("abandoned attempt image listing returned an invalid image ID")
		}
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	return ids, nil
}

// CleanupPendingError defers cleanup of an unresolved attempt until its quiet
// period ends. It does not consume the bounded cleanup budget.
type CleanupPendingError struct {
	Until time.Time
	Err   error
}

func (e *CleanupPendingError) Error() string { return e.Err.Error() }
func (e *CleanupPendingError) Unwrap() error { return e.Err }

// cleanupNotYetDue marks an unresolved outcome as waiting for its quiet
// period. Without a durable timestamp it stays an ordinary bounded failure.
func cleanupNotYetDue(a Artifact, err error) error {
	if a.UpdatedAt.IsZero() {
		return err
	}
	return &CleanupPendingError{Until: a.UpdatedAt.Add(abandonedAttemptQuietPeriod), Err: err}
}

func dockerImageMissing(output []byte) bool {
	message := strings.ToLower(string(output))
	return strings.Contains(message, "no such image") || strings.Contains(message, "not found")
}

func (b BuildxBuilder) verifyCleanupAttempt(ctx context.Context, a Artifact, attempt *MaterializationAttempt) error {
	if !immutableDependencyID.MatchString("sha256:"+attempt.ID) || attempt.Locator != "pandbox-artifact:"+attempt.ID {
		return errors.New("invalid materialization cleanup attempt")
	}
	engine, err := b.engineIdentity(ctx)
	if err != nil {
		return err
	}
	if engine.EngineID != attempt.EngineID || engine.Platform != a.Platform {
		return errors.New("materialization cleanup belongs to another Engine or platform")
	}
	return nil
}

// Recover both temporary build inputs after a failed attempt or a recovered
// candidate. Remove only verified attempt aliases, never shared image IDs.
func (b BuildxBuilder) cleanupAttemptAliases(ctx context.Context, a Artifact, attempt *MaterializationAttempt) error {
	if err := b.verifyCleanupAttempt(ctx, a, attempt); err != nil {
		return err
	}
	binary := first(b.DockerBinary, "docker")
	for _, prefix := range []string{"pandbox-build-base:", "pandbox-build-prerequisite:"} {
		alias := prefix + attempt.ID[:32]
		output, err := runOwnedCommand(ctx, exec.Command(binary, "image", "inspect", "--format", "{{.Id}}", alias))
		if err != nil {
			if strings.Contains(strings.ToLower(string(output)), "no such image") || strings.Contains(strings.ToLower(string(output)), "not found") {
				continue
			}
			return classifyArtifactExecution(err, output, "artifact_cleanup", ctx.Err())
		}
		expected := a.BaseImage
		if prefix == "pandbox-build-prerequisite:" {
			metadata, err := workspaceBaseMetadata(ctx, binary, a.BaseImage)
			if err != nil {
				return err
			}
			expected, err = b.workspacePrerequisite(ctx, metadata.Prerequisite, a.Platform)
			if err != nil {
				return err
			}
		}
		if !immutableDependencyID.MatchString(expected) || strings.TrimSpace(string(output)) != expected {
			return errors.New("materialization cleanup alias identity mismatch")
		}
		if _, err := runOwnedCommand(ctx, exec.Command(binary, "image", "rm", alias)); err != nil {
			return err
		}
	}
	return nil
}

func prepareMaterializationAttempt(ctx context.Context, builder localEngineInspector, a Artifact) (*MaterializationAttempt, error) {
	engine, err := builder.engineIdentity(ctx)
	if err != nil {
		return nil, err
	}
	if a.Attempt != nil {
		if a.Attempt.EngineID != engine.EngineID {
			return nil, &ClassifiedError{Class: FailureConfiguration, Code: "artifact_engine_mismatch", Stage: "materializing", Message: "The saved attempt belongs to another Engine."}
		}
		if !a.Attempt.Finished || a.Attempt.Candidate != nil || a.Attempt.Output != nil {
			return a.Attempt, nil
		}
		// Only an acknowledged completed failure with an absent own locator can
		// start another build. Unknown Docker reads preserve the previous attempt.
		concrete, ok := builder.(BuildxBuilder)
		if !ok {
			return a.Attempt, nil
		}
		output, err := runOwnedCommand(ctx, exec.Command(first(concrete.DockerBinary, "docker"), "image", "inspect", a.Attempt.Locator))
		if err == nil {
			return a.Attempt, nil
		}
		missing := strings.Contains(strings.ToLower(string(output)), "no such image") || strings.Contains(strings.ToLower(string(output)), "not found")
		if !missing {
			return nil, classifyArtifactExecution(err, output, "materializing", ctx.Err())
		}
		if concrete.ManagedBuilder {
			if err := concrete.cleanupManagedOutput(ctx, a, a.Attempt); err != nil {
				return nil, err
			}
		}
	}
	id := sha256Hex([]byte(fmt.Sprintf("%s\x00%s\x00%d", a.BuildKey, a.Claimant, a.Generation)))
	return &MaterializationAttempt{ID: id, Locator: "pandbox-artifact:" + id, EngineID: engine.EngineID, Generation: a.Generation, Claimant: a.Claimant}, nil
}
func localMaterializerFailure(code string) bool {
	switch code {
	case "artifact_storage_full", "artifact_operation_denied", "artifact_engine_mismatch", "engine_unavailable", "engine_identity_missing", "builder_inspect_unavailable", "local_materializer_probe_unknown":
		return true
	}
	return false
}

func safeLocalDigest(value string) string {
	if (artifact.LocalImage{EngineID: "diagnostic", Platform: "linux/amd64", ImageID: value}).Validate() != nil {
		return "missing-or-invalid"
	}
	return value
}

func safeLocalDescriptor(descriptor *localImageDescriptor) string {
	if descriptor == nil {
		return "missing"
	}
	media := "unsupported"
	switch descriptor.MediaType {
	case "application/vnd.oci.image.manifest.v1+json", "application/vnd.docker.distribution.manifest.v2+json", "application/vnd.oci.image.index.v1+json", "application/vnd.docker.distribution.manifest.list.v2+json":
		media = descriptor.MediaType
	}
	return safeLocalDigest(descriptor.Digest) + ":" + media
}
