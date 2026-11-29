package tools

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"golang.org/x/sys/unix"
)

// Each preparation owns its spool. Buildx requests blobs from the client
// session on demand, so the builder needs no registry or input mount.
const (
	maxBuildInputSpool = 6 << 30
	maxLayoutMetadata  = 1 << 20
	maxLayoutEntries   = 4096
)

const dockerImageManifest = "application/vnd.docker.distribution.manifest.v2+json"
const dockerImageIndex = "application/vnd.docker.distribution.manifest.list.v2+json"

func (b BuildxBuilder) localOCIContext(ctx context.Context, directory, reference, imageID, platform string) (string, error) {
	mutable, err := mutableInputReference(reference)
	if err != nil || !mutable || !localInputIdentity.MatchString(imageID) {
		return "", errors.New("OCI build context requires a named alias and an exact local image ID")
	}
	image, err := b.inspectBuildInput(ctx, reference)
	if err != nil || image.ID != imageID || image.Os+"/"+image.Architecture != platform {
		return "", errors.New("OCI build input does not match the frozen local image and platform")
	}
	layout, err := os.MkdirTemp(directory, "input-")
	if err != nil {
		return "", err
	}
	args := []string{"image", "save", "--platform", platform, imageID}
	if image.Descriptor != nil {
		// Keep the exact target descriptor of a containerd image. A filtered
		// export may replace a manifest list with its selected manifest.
		args = []string{"image", "save", imageID}
	}
	started := time.Now()
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := runOwnedCommandStreams(ctx, exec.Command(first(b.DockerBinary, "docker"), args...), writer, &commandOutput{})
		_ = writer.CloseWithError(err)
		done <- err
	}()
	blobs, archiveErr := unpackBuildLayout(reader, layout)
	_ = reader.CloseWithError(archiveErr)
	saveErr := <-done
	if err := errors.Join(archiveErr, saveErr, ctx.Err()); err != nil {
		return "", fmt.Errorf("export exact local image as OCI layout: %w", err)
	}
	streamDuration := time.Since(started)
	manifest, err := proveBuildLayout(layout, blobs, image, platform)
	if err != nil {
		return "", err
	}
	// Buildx parses ':' and '@' inside layout locator syntax.
	if !filepath.IsAbs(layout) || strings.ContainsAny(layout, ":@\r\n") {
		return "", errors.New("invalid private OCI input layout path")
	}
	var size int64
	for _, bytes := range blobs {
		size += bytes
	}
	slog.InfoContext(ctx, "Managed BuildKit input staged", "event", "buildkit_oci_input", "bytes", size,
		"engine_save_and_worker_unpack_ms", streamDuration.Milliseconds(), "identity_proof_ms", (time.Since(started) - streamDuration).Milliseconds())
	return reference + "=oci-layout://" + layout + "@" + manifest.String(), nil
}

func unpackBuildLayout(source io.Reader, directory string) (map[digest.Digest]int64, error) {
	limit := &io.LimitedReader{R: source, N: maxBuildInputSpool + 1}
	archive := tar.NewReader(limit)
	blobs := make(map[digest.Digest]int64)
	seen := make(map[string]bool)
	if err := os.MkdirAll(filepath.Join(directory, "blobs", "sha256"), 0700); err != nil {
		return nil, err
	}
	var disk unix.Statfs_t
	if err := unix.Statfs(directory, &disk); err != nil {
		return nil, fmt.Errorf("observe private OCI spool capacity: %w", err)
	}
	available := uint64(disk.Bsize) * disk.Bavail
	const freeReserve = 512 << 20
	for entries := 0; ; entries++ {
		header, err := archive.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if entries >= maxLayoutEntries || header.Size < 0 || header.Size >= limit.N {
			return nil, errors.New("local image archive exceeds the preparation spool limit")
		}
		name := strings.TrimPrefix(header.Name, "./")
		leaf, blob := strings.CutPrefix(name, "blobs/sha256/")
		id := digest.Digest("sha256:" + leaf)
		if blob && leaf != "" && id.Validate() != nil {
			return nil, errors.New("invalid OCI blob path")
		}
		if !blob || leaf == "" {
			blob = false
			if name != "index.json" && name != "oci-layout" {
				continue
			}
			if header.Size > maxLayoutMetadata {
				return nil, errors.New("OCI layout metadata exceeds the size limit")
			}
		}
		if uint64(header.Size)+freeReserve > available {
			return nil, fmt.Errorf("insufficient disk space for the private OCI spool: %w", unix.ENOSPC)
		}
		available -= uint64(header.Size)
		if seen[name] || header.Typeflag != tar.TypeReg {
			return nil, errors.New("duplicate or non-regular entry in OCI layout")
		}
		seen[name] = true
		file, err := os.OpenFile(filepath.Join(directory, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return nil, err
		}
		hash := sha256.New()
		written, copyErr := io.Copy(io.MultiWriter(file, hash), archive)
		if err := errors.Join(copyErr, file.Close()); err != nil {
			return nil, err
		}
		if written != header.Size || (blob && hex.EncodeToString(hash.Sum(nil)) != leaf) {
			return nil, errors.New("OCI layout blob failed size or digest verification")
		}
		if blob {
			blobs[id] = written
		}
	}
	// Drain the tar terminator and padding, and still require a successful
	// Engine command. An incomplete or oversized stream cannot prove identity.
	if _, err := io.Copy(io.Discard, limit); err != nil {
		return nil, err
	}
	if limit.N <= 0 || !seen["index.json"] || !seen["oci-layout"] {
		return nil, errors.New("incomplete or oversized OCI image layout in the Engine export")
	}
	return blobs, nil
}

func proveBuildLayout(root string, blobs map[digest.Digest]int64, image localInputImage, platform string) (digest.Digest, error) {
	var layout oci.ImageLayout
	if err := readLayoutJSON(filepath.Join(root, "oci-layout"), &layout); err != nil || layout.Version != oci.ImageLayoutVersion {
		return "", errors.New("unsupported OCI layout version in Engine export")
	}
	var index oci.Index
	if err := readLayoutJSON(filepath.Join(root, "index.json"), &index); err != nil || index.SchemaVersion != 2 {
		return "", errors.New("invalid OCI index in Engine export")
	}
	id := digest.Digest(image.ID)
	var candidates []oci.Descriptor
	if image.Descriptor == nil {
		candidates = index.Manifests
	} else {
		if image.Descriptor.Digest != image.ID {
			return "", errors.New("the Engine image descriptor does not match the frozen ID")
		}
		for _, descriptor := range index.Manifests {
			if descriptor.Digest == id && descriptor.MediaType == image.Descriptor.MediaType {
				candidates = append(candidates, descriptor)
			}
		}
	}
	var selected digest.Digest
	for _, candidate := range candidates {
		manifest, err := findBuildManifest(root, blobs, candidate, image.Descriptor == nil, id, platform, 0)
		if err != nil {
			return "", err
		}
		if manifest == "" {
			continue
		}
		if selected != "" && selected != manifest {
			return "", errors.New("ambiguous native manifests in the Engine export")
		}
		selected = manifest
	}
	if selected == "" {
		return "", errors.New("OCI layout does not prove the frozen native Engine image")
	}
	return selected, nil
}

func isOCIIndex(mediaType string) bool {
	return mediaType == oci.MediaTypeImageIndex || mediaType == dockerImageIndex
}

func findBuildManifest(root string, blobs map[digest.Digest]int64, candidate oci.Descriptor, classic bool, id digest.Digest, platform string, depth int) (digest.Digest, error) {
	if depth > 4 {
		return "", errors.New("OCI manifest index nesting exceeds the limit")
	}
	if candidate.Platform != nil && candidate.Platform.OS+"/"+candidate.Platform.Architecture != platform {
		return "", nil
	}
	if isOCIIndex(candidate.MediaType) {
		var index oci.Index
		if err := readLayoutBlobJSON(root, blobs, candidate, &index); err != nil || index.SchemaVersion != 2 {
			return "", errors.New("invalid nested OCI index in Engine export")
		}
		var selected digest.Digest
		for _, child := range index.Manifests {
			manifest, err := findBuildManifest(root, blobs, child, classic, id, platform, depth+1)
			if err != nil {
				return "", err
			}
			if manifest != "" {
				if selected != "" && selected != manifest {
					return "", errors.New("OCI index contains ambiguous native manifests")
				}
				selected = manifest
			}
		}
		return selected, nil
	}
	if candidate.MediaType != oci.MediaTypeImageManifest && candidate.MediaType != dockerImageManifest {
		return "", nil
	}
	var manifest oci.Manifest
	if err := readLayoutBlobJSON(root, blobs, candidate, &manifest); err != nil || manifest.SchemaVersion != 2 {
		return "", errors.New("invalid OCI image manifest in Engine export")
	}
	if classic && manifest.Config.Digest != id {
		return "", nil
	}
	var config oci.Image
	if err := readLayoutBlobJSON(root, blobs, manifest.Config, &config); err != nil {
		return "", errors.New("invalid OCI image config in Engine export")
	}
	if config.OS+"/"+config.Architecture != platform {
		return "", nil
	}
	for _, layer := range manifest.Layers {
		if size, found := blobs[layer.Digest]; !found || size != layer.Size {
			return "", errors.New("OCI layout is missing a verified native image layer")
		}
	}
	return candidate.Digest, nil
}

func readLayoutBlobJSON(root string, blobs map[digest.Digest]int64, descriptor oci.Descriptor, result any) error {
	if size, found := blobs[descriptor.Digest]; !found || size != descriptor.Size || size > maxLayoutMetadata {
		return errors.New("missing or invalid OCI descriptor blob")
	}
	return readLayoutJSON(filepath.Join(root, "blobs", "sha256", descriptor.Digest.Encoded()), result)
}

func readLayoutJSON(name string, result any) error {
	data, err := os.ReadFile(name)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, result)
}
