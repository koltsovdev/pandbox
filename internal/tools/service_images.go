package tools

import (
	"context"
	"errors"
	"net/http"
	"os/exec"
	"regexp"
	"strings"

	"github.com/koltsovdev/pandbox/internal/environment"
)

var serviceExactVersion = regexp.MustCompile(`^[0-9]+(?:\.[0-9]+){1,3}$`)

type ServiceImageResolver struct {
	Client       *http.Client
	Endpoint     string
	DockerBinary string
}

type dockerHubTag struct {
	Name   string `json:"name"`
	Digest string `json:"digest"`
	Images []struct {
		OS           string `json:"os"`
		Architecture string `json:"architecture"`
		Digest       string `json:"digest"`
	} `json:"images"`
}

// Materialize only the immutable resolved index. This is safe to repeat after
// local Docker cache eviction and cannot drift to a new tag.
func (r ServiceImageResolver) Materialize(ctx context.Context, manifest environment.Service, platform string) error {
	binary := r.DockerBinary
	if binary == "" {
		binary = "docker"
	}
	if !strings.Contains(manifest.Image, "@sha256:") || manifest.PlatformDigest == "" {
		return errors.New("service image identity is not frozen")
	}
	if output, err := runOwnedCommand(ctx, exec.Command(binary, "pull", "--platform", platform, manifest.Image)); err != nil {
		return classifyArtifactExecution(err, output, "service_images", ctx.Err())
	}
	output, err := runOwnedCommand(ctx, exec.Command(binary, "image", "inspect", "--format", "{{.Os}}/{{.Architecture}}", manifest.Image))
	if err != nil {
		return classifyArtifactExecution(err, output, "service_images", ctx.Err())
	}
	if strings.TrimSpace(string(output)) != platform {
		return errors.New("materialized service image platform differs from frozen resolution")
	}
	return nil
}
