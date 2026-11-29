package tools

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestLocalExporterMetadataKeepsConfigAndEngineDescriptorDistinct(t *testing.T) {
	config := "sha256:" + strings.Repeat("c", 64)
	manifest := "sha256:" + strings.Repeat("d", 64)
	descriptor := localImageDescriptor{Digest: manifest, MediaType: "application/vnd.oci.image.manifest.v1+json", Annotations: map[string]string{"config.digest": config}}
	metadata := localExporterMetadata{ConfigDigest: config, ManifestDigest: manifest, Descriptor: &descriptor}
	raw, _ := json.Marshal(metadata)
	classic := localTestImage(config)
	containerd := localTestImage(manifest)
	if err := validateLocalExporterMetadata(classic, raw, nil); err != nil {
		t.Fatalf("classic Engine config identity: %v", err)
	}
	if err := validateLocalExporterMetadata(containerd, raw, &descriptor); err != nil {
		t.Fatalf("containerd Engine target identity: %v", err)
	}
	for _, test := range []struct {
		name   string
		mutate func(*localExporterMetadata, **localImageDescriptor)
	}{
		{"manifest without Engine proof", func(_ *localExporterMetadata, observed **localImageDescriptor) { *observed = nil }},
		{"wrong Engine descriptor", func(_ *localExporterMetadata, observed **localImageDescriptor) { (*observed).Digest = config }},
		{"wrong exporter manifest", func(result *localExporterMetadata, _ **localImageDescriptor) { result.ManifestDigest = config }},
		{"invalid config digest", func(result *localExporterMetadata, _ **localImageDescriptor) { result.ConfigDigest = "invalid" }},
		{"wrong exporter descriptor", func(result *localExporterMetadata, _ **localImageDescriptor) { result.Descriptor.Digest = config }},
		{"missing exporter descriptor", func(result *localExporterMetadata, _ **localImageDescriptor) { result.Descriptor = nil }},
		{"wrong config annotation", func(result *localExporterMetadata, _ **localImageDescriptor) {
			result.Descriptor.Annotations = map[string]string{"config.digest": manifest}
		}},
		{"unsupported descriptor", func(result *localExporterMetadata, observed **localImageDescriptor) {
			result.Descriptor.MediaType = "application/vnd.oci.image.index.v1+json"
			(*observed).MediaType = result.Descriptor.MediaType
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			result, observed := metadata, descriptor
			exporter := descriptor
			result.Descriptor = &exporter
			observation := &observed
			test.mutate(&result, &observation)
			raw, _ := json.Marshal(result)
			if err := validateLocalExporterMetadata(containerd, raw, observation); err == nil {
				t.Fatal("unproven local/exporter identity was accepted")
			}
		})
	}
}

func TestLocalExporterDiagnosticRejectsArbitraryMetadata(t *testing.T) {
	unsafe := "password=secret\n"
	if got := safeLocalDescriptor(&localImageDescriptor{Digest: unsafe, MediaType: unsafe}); got != "missing-or-invalid:unsupported" {
		t.Fatalf("unsafe exporter data entered diagnostics: %q", got)
	}
}

// Captured Docker 29.1.3/docker-driver canary contract: the exporter omits
// config.digest but its single-image descriptor equals the Engine descriptor.
func TestLocalExporterDescriptorWithoutConfigDigest(t *testing.T) {
	manifest := "sha256:a858875ce193dc00cc2b183bc537d1f59e694dc950e712bb88d62862b33d3501"
	descriptor := localImageDescriptor{Digest: manifest, MediaType: "application/vnd.docker.distribution.manifest.v2+json"}
	raw, _ := json.Marshal(localExporterMetadata{ManifestDigest: manifest, Descriptor: &descriptor})
	if err := validateLocalExporterMetadata(localTestImage(manifest), raw, &descriptor); err != nil {
		t.Fatalf("actual Engine/exporter descriptor proof: %v", err)
	}
	if err := validateLocalExporterMetadata(localTestImage(manifest), raw, nil); err == nil {
		t.Fatal("missing config digest accepted without actual Engine descriptor")
	}
	wrong := descriptor
	wrong.Digest = "sha256:" + strings.Repeat("e", 64)
	if err := validateLocalExporterMetadata(localTestImage(manifest), raw, &wrong); err == nil {
		t.Fatal("mismatched Engine descriptor accepted without config metadata")
	}
}
