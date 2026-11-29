package tools

import (
	"context"
	"encoding/json"
	"errors"
	referencepkg "github.com/distribution/reference"
	"os/exec"
	"sort"
	"strings"
)

type localInputImage struct {
	ID               string `json:"Id"`
	Os, Architecture string
	Config           struct{ Labels map[string]string }
	RepoDigests      []string
	Descriptor       *localImageDescriptor
}

func (b BuildxBuilder) inspectBuildInput(ctx context.Context, reference string) (localInputImage, error) {
	var image localInputImage
	output, err := runOwnedInspection(ctx, exec.Command(first(b.DockerBinary, "docker"), "image", "inspect", "--format", "{{json .}}", reference))
	if err != nil || json.Unmarshal(output, &image) != nil || !localInputIdentity.MatchString(image.ID) {
		return image, errors.New("cannot establish exact local build input identity")
	}
	return image, nil
}

func (binding localBuildInputs) ownsInput(image localInputImage) bool {
	for _, id := range binding.InputIDs {
		if image.ID == id {
			return true
		}
	}
	for key, value := range binding.ResourceLabels {
		if image.Config.Labels[key] != value {
			return false
		}
	}
	return true
}

func mutableInputReference(reference string) (bool, error) {
	if strings.ContainsAny(reference, "=, \t\r\n\x00") || strings.HasPrefix(reference, "-") {
		return false, errors.New("invalid explicit build input reference")
	}
	named, err := referencepkg.ParseNormalizedNamed(reference)
	if err != nil {
		return false, errors.New("invalid explicit build input reference")
	}
	_, immutable := named.(referencepkg.Canonical)
	return !immutable, nil
}

func (b BuildxBuilder) localBuildContext(ctx context.Context, binding *localBuildInputs, reference string) (string, error) {
	mutable, err := mutableInputReference(reference)
	if err != nil || !mutable {
		return "", err
	}
	image, err := b.inspectBuildInput(ctx, reference)
	if err != nil {
		return "", err
	}
	if image.Os+"/"+image.Architecture != binding.Platform {
		return "", errors.New("local build input platform mismatch")
	}
	if !binding.ownsInput(image) {
		return "", errors.New("local build input is neither frozen nor owned by this workload")
	}
	digest, err := b.publishLocalInput(ctx, binding, image)
	if err != nil {
		return "", err
	}
	// Resolve the mutable caller alias again before Solve, after publication.
	current, err := b.inspectBuildInput(ctx, reference)
	if err != nil || current.ID != image.ID {
		return "", errors.New("local build input changed during publication")
	}
	return reference + "=docker-image://" + binding.Repository + "@" + digest, nil
}

// LocalBuildContextArguments passes the recipe owner's explicit local inputs
// through native immutable contexts; it never rewrites Dockerfiles or layers.
func (b BuildxBuilder) LocalBuildContextArguments(ctx context.Context, references ...string) ([]string, error) {
	name, binding, err := b.selectedLocalBuilder(ctx)
	if err != nil || binding == nil {
		return nil, err
	}
	args, seen := []string{"--builder", name}, map[string]bool{}
	sort.Strings(references)
	for _, reference := range references {
		if reference == "" || reference == "scratch" || seen[reference] {
			continue
		}
		seen[reference] = true
		argument, err := b.localBuildContext(ctx, binding, reference)
		if err != nil {
			return nil, err
		}
		if argument != "" {
			args = append(args, "--build-context", argument)
		}
	}
	return args, nil
}
