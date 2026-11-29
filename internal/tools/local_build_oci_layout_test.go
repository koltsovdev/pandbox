package tools

import (
	"archive/tar"
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/opencontainers/go-digest"
	"github.com/opencontainers/image-spec/specs-go"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
)

func TestLocalBuildLayoutProvesFrozenEngineInput(t *testing.T) {
	version := specs.Versioned{SchemaVersion: 2}
	platform := oci.Platform{OS: "linux", Architecture: "arm64"}
	for _, store := range []string{"classic", "containerd-manifest", "containerd-index"} {
		t.Run(store, func(t *testing.T) {
			files := make(map[string][]byte)
			add := func(media string, data []byte) oci.Descriptor {
				id := digest.FromBytes(data)
				files["blobs/sha256/"+id.Encoded()] = data
				return oci.Descriptor{MediaType: media, Digest: id, Size: int64(len(data))}
			}
			encode := func(value any) []byte {
				t.Helper()
				data, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				return data
			}
			layer := add(oci.MediaTypeImageLayer, []byte("fixture-layer"))
			config := add(oci.MediaTypeImageConfig, encode(oci.Image{Platform: platform}))
			manifest := add(oci.MediaTypeImageManifest, encode(oci.Manifest{Versioned: version, Config: config, Layers: []oci.Descriptor{layer}}))
			manifest.Platform = &platform
			id, target := config.Digest, manifest
			image := localInputImage{Os: "linux", Architecture: "arm64"}
			if store != "classic" {
				if store == "containerd-index" {
					nonNative := oci.Descriptor{Platform: &oci.Platform{OS: "linux", Architecture: "amd64"}}
					target = add(oci.MediaTypeImageIndex, encode(oci.Index{Versioned: version, Manifests: []oci.Descriptor{nonNative, manifest}}))
				}
				id = target.Digest
				image.Descriptor = &localImageDescriptor{Digest: id.String(), MediaType: target.MediaType}
			}
			image.ID = id.String()
			files["index.json"] = encode(oci.Index{Versioned: version, Manifests: []oci.Descriptor{target}})
			files["oci-layout"] = encode(oci.ImageLayout{Version: oci.ImageLayoutVersion})
			root := t.TempDir()
			blobs, err := unpackBuildLayout(layoutArchive(t, files), root)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := proveBuildLayout(root, blobs, image, "linux/arm64"); err != nil || got != manifest.Digest {
				t.Fatalf("manifest = %q, %v", got, err)
			}
			if _, err := proveBuildLayout(root, blobs, image, "linux/amd64"); err == nil {
				t.Fatal("wrong platform passed")
			}
			wrongImage := image
			wrongImage.ID = "sha256:" + strings.Repeat("a", 64)
			if _, err := proveBuildLayout(root, blobs, wrongImage, "linux/arm64"); err == nil {
				t.Fatal("wrong frozen image identity passed")
			}
			delete(blobs, layer.Digest)
			if _, err := proveBuildLayout(root, blobs, image, "linux/arm64"); err == nil {
				t.Fatal("missing layer passed")
			}
			files["blobs/sha256/"+layer.Digest.Encoded()] = []byte("different content")
			if _, err := unpackBuildLayout(layoutArchive(t, files), t.TempDir()); err == nil {
				t.Fatal("blob with a wrong digest passed")
			}
		})
	}
}

func layoutArchive(t *testing.T, files map[string][]byte) *bytes.Buffer {
	t.Helper()
	var out bytes.Buffer
	writer := tar.NewWriter(&out)
	for name, data := range files {
		if err := writer.WriteHeader(&tar.Header{Name: name, Size: int64(len(data)), Mode: 0600, Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return &out
}
