package tools

import (
	"context"
	"errors"
	"os/exec"
	"strings"
)

func localInputTag(binding *localBuildInputs, image localInputImage) string {
	return binding.Repository + ":" + strings.TrimPrefix(image.ID, "sha256:")
}

func (b BuildxBuilder) publishedInputDigest(ctx context.Context, binding *localBuildInputs, image localInputImage) string {
	existing, err := b.inspectBuildInput(ctx, localInputTag(binding, image))
	if err != nil || existing.ID != image.ID {
		return ""
	}
	for _, reference := range existing.RepoDigests {
		candidate := strings.TrimPrefix(reference, binding.Repository+"@")
		if strings.HasPrefix(reference, binding.Repository+"@") && localInputIdentity.MatchString(candidate) {
			return candidate
		}
	}
	return ""
}

func (b BuildxBuilder) confirmPublishedInput(ctx context.Context, binding *localBuildInputs, image localInputImage, digest string) error {
	published, err := b.inspectBuildInput(ctx, localInputTag(binding, image))
	if err != nil || published.ID != image.ID {
		return errors.New("local registry publication changed the frozen Engine image")
	}
	for _, reference := range published.RepoDigests {
		if reference == binding.Repository+"@"+digest {
			return nil
		}
	}
	return errors.New("local registry publication digest is not bound to its Engine image")
}

func (b BuildxBuilder) publishLocalInput(ctx context.Context, binding *localBuildInputs, image localInputImage) (string, error) {
	if digest := b.publishedInputDigest(ctx, binding, image); digest != "" {
		return digest, nil
	}
	binary, target := first(b.DockerBinary, "docker"), localInputTag(binding, image)
	if _, err := runOwnedCommand(ctx, exec.Command(binary, "image", "tag", image.ID, target)); err != nil {
		return "", errors.New("cannot tag the owned local registry input")
	}
	output, err := runOwnedCommand(ctx, exec.Command(binary, "push", target))
	match := pushedInputDigest.FindSubmatch(output)
	if err != nil || len(match) != 2 {
		return "", errors.New("local registry input publication did not return a manifest digest")
	}
	digest := string(match[1])
	return digest, b.confirmPublishedInput(ctx, binding, image, digest)
}
