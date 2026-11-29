package tools

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/koltsovdev/pandbox/internal/artifact"
	"os/exec"
	"strings"
)

func newMaterializationOutput(repository string, data []byte) (*MaterializationOutput, error) {
	var metadata localExporterMetadata
	if len(data) > 1<<20 || json.Unmarshal(data, &metadata) != nil || !localInputRepository.MatchString(repository) || !localInputIdentity.MatchString(metadata.ManifestDigest) || !localInputIdentity.MatchString(metadata.ConfigDigest) {
		return nil, localExporterIdentityError()
	}
	if descriptor := metadata.Descriptor; descriptor != nil {
		if descriptor.Digest != metadata.ManifestDigest || (descriptor.MediaType != "application/vnd.oci.image.manifest.v1+json" && descriptor.MediaType != "application/vnd.docker.distribution.manifest.v2+json") {
			return nil, localExporterIdentityError()
		}
		// Persist only identity evidence, not arbitrary exporter annotations.
		annotations := map[string]string{}
		if config := descriptor.Annotations["config.digest"]; config != "" {
			if config != metadata.ConfigDigest {
				return nil, localExporterIdentityError()
			}
			annotations["config.digest"] = config
		}
		metadata.Descriptor = &localImageDescriptor{Digest: descriptor.Digest, MediaType: descriptor.MediaType, Annotations: annotations}
	}
	return &MaterializationOutput{Repository: repository, Metadata: metadata}, nil
}

// Import is an idempotent continuation of the existing materialization attempt,
// not permission for another Solve. The native immutable digest and ordinary
// Engine/artifact verifier, never a mutable output tag, authorize its result.
func (b BuildxBuilder) importLocalOutput(ctx context.Context, a Artifact, attempt *MaterializationAttempt) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := b.verifyCleanupAttempt(ctx, a, attempt); err != nil {
		return err
	}
	_, binding, err := b.selectedLocalBuilder(ctx)
	if err != nil {
		return err
	}
	if attempt.Output == nil || binding == nil || attempt.Output.Repository != binding.Repository {
		return errors.New("saved local output does not belong to the exact current transport")
	}
	data, err := json.Marshal(attempt.Output.Metadata)
	if err != nil {
		return err
	}
	if _, err := newMaterializationOutput(attempt.Output.Repository, data); err != nil {
		return err
	}
	// A lost Tag/Candidate acknowledgement may already have left the exact
	// local image. Verify it; do not redownload it or overwrite another alias.
	markMaterializerStep(ctx, probeInspect)
	if local, inspectErr := b.inspectAttempt(ctx, a, attempt); inspectErr == nil {
		return b.verifyLocalExporterMetadata(ctx, local, data)
	} else {
		var failure *ClassifiedError
		if errors.As(inspectErr, &failure) && failure.Class == FailureIntegrity {
			return inspectErr
		}
	}
	binary := first(b.DockerBinary, "docker")
	immutable := attempt.Output.Repository + "@" + attempt.Output.Metadata.ManifestDigest
	markMaterializerStep(ctx, probeImport)
	output, err := runOwnedCommand(ctx, exec.Command(binary, "pull", "--platform", a.Platform, immutable))
	if err != nil {
		return classifyArtifactExecution(err, output, "materializing", ctx.Err())
	}
	markMaterializerStep(ctx, probeInspect)
	image, err := b.inspectBuildInput(ctx, immutable)
	if err != nil || image.Os+"/"+image.Architecture != a.Platform {
		return errors.New("immutable local output import has an invalid Engine identity or platform")
	}
	for key, value := range b.ImageLabels {
		if image.Config.Labels[key] != value {
			return errors.New("immutable local output import has foreign workload ownership")
		}
	}
	for key, value := range map[string]string{"io.pandbox.artifact-owner": b.OwnerScope, "io.pandbox.artifact-attempt": attempt.ID, "io.pandbox.artifact-build-key": a.BuildKey, "io.pandbox.artifact-input": a.BuildInputDigest} {
		if image.Config.Labels[key] != value {
			return errors.New("immutable local output import does not match its materialization attempt")
		}
	}
	local := artifact.LocalImage{EngineID: attempt.EngineID, ImageID: image.ID, Platform: a.Platform}
	markMaterializerStep(ctx, probeExporter)
	if err := b.verifyLocalExporterMetadata(ctx, local, data); err != nil {
		return err
	}
	// Pull must not have changed the Engine or replaced the bound resources.
	markMaterializerStep(ctx, probeBinding)
	if _, _, err := b.selectedLocalBuilder(ctx); err != nil {
		return err
	}
	markMaterializerStep(ctx, probeImport)
	alias, aliasErr := runOwnedInspection(ctx, exec.Command(binary, "image", "inspect", "--format", "{{.Id}}", attempt.Locator))
	if aliasErr == nil {
		if strings.TrimSpace(string(alias)) != local.ImageID {
			return errors.New("materialization output alias is already bound to another image")
		}
	} else if !strings.Contains(strings.ToLower(string(alias)), "no such image") && !strings.Contains(strings.ToLower(string(alias)), "not found") {
		return classifyArtifactExecution(aliasErr, alias, "materializing", ctx.Err())
	}
	if _, err := runOwnedCommand(ctx, exec.Command(binary, "image", "tag", local.ImageID, attempt.Locator)); err != nil {
		return err
	}
	return nil
}

func (b BuildxBuilder) cleanupLocalOutputAlias(ctx context.Context, attempt *MaterializationAttempt) error {
	if attempt.Output == nil {
		return nil
	}
	if attempt.Candidate == nil || attempt.Candidate.Validate() != nil || attempt.Candidate.EngineID != attempt.EngineID {
		return errors.New("local output alias cleanup has no confirmed Engine candidate")
	}
	_, binding, err := b.selectedLocalBuilder(ctx)
	if err != nil || binding == nil || binding.Repository != attempt.Output.Repository || binding.EngineID != attempt.EngineID {
		return errors.New("local output alias cleanup belongs to another Engine or transport")
	}
	immutable := attempt.Output.Repository + "@" + attempt.Output.Metadata.ManifestDigest
	binary := first(b.DockerBinary, "docker")
	output, inspectErr := runOwnedInspection(ctx, exec.Command(binary, "image", "inspect", "--format", "{{json .}}", immutable))
	if inspectErr != nil {
		// A previous successful cleanup is not permission to remove anything else.
		if strings.Contains(strings.ToLower(string(output)), "no such image") || strings.Contains(strings.ToLower(string(output)), "not found") {
			return nil
		}
		return classifyArtifactExecution(inspectErr, output, "artifact_cleanup", ctx.Err())
	}
	var image localInputImage
	if json.Unmarshal(output, &image) != nil || image.ID != attempt.Candidate.ImageID {
		return errors.New("local output alias no longer names its confirmed candidate")
	}
	_, err = runOwnedCommand(ctx, exec.Command(binary, "image", "rm", immutable))
	return err
}
