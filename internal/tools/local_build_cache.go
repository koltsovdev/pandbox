package tools

import (
	"context"
	"errors"
	"log"
	"os/exec"
	"regexp"
)

var dependencyCacheKey = regexp.MustCompile(`^[a-f0-9]{64}$`)

func (b BuildxBuilder) localBuildArguments(ctx context.Context, engine localEngineDetails) ([]string, string, error) {
	_, binding, err := b.selectedLocalBuilder(ctx)
	if err != nil {
		return nil, "", err
	}
	if binding != nil {
		// Reuse the already-owned loopback transport. Native image Push/Pull
		// reuses Engine layers; --load streams every parent layer for each small
		// result. The ordinary artifact verifier still proves the imported ID.
		args := []string{"--output=type=image,push=true,registry.insecure=true,oci-mediatypes=true,compression=zstd,compression-level=3"}
		err = b.recordLocalCache()
		return args, "registry-local", err
	}
	if b.ManagedBuilder {
		args, err := b.managedBuildArguments()
		return args, "docker", err
	}
	output, err := runOwnedCommand(ctx, exec.Command(first(b.DockerBinary, "docker"), "buildx", "inspect", first(b.Builder, "default")))
	if err != nil {
		return nil, "", classifyArtifactExecution(err, output, "builder_preflight", ctx.Err())
	}
	// A builder name does not establish where its exporter stores images.
	if buildxDriver(output) != "docker" {
		return nil, "", &ClassifiedError{Class: FailureConfiguration, Code: "buildx_driver_unsupported", Stage: "builder_preflight", Message: "Local materialization requires the Docker driver"}
	}
	args, exporter := []string{"--load"}, "docker"
	if engine.Containerd {
		args = []string{"--output=type=image,store=true,push=false,oci-mediatypes=true,compression=zstd,compression-level=3"}
		exporter = "image"
	}
	err = b.recordLocalCache()
	return args, exporter, err
}

func (b BuildxBuilder) managedBuildArguments() ([]string, error) {
	return []string{"--load"}, b.recordLocalCache()
}

func (b BuildxBuilder) recordLocalCache() error {
	if b.workspaceCacheKey == "" {
		return nil
	}
	if !dependencyCacheKey.MatchString(b.workspaceCacheKey) {
		return errors.New("invalid workspace dependency cache identity")
	}
	log.Printf("workspace build dependency_key=%s cache=local", b.workspaceCacheKey)
	return nil
}
