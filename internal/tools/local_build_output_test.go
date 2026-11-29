package tools

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func outputTransportFixture(t *testing.T) (BuildxBuilder, Artifact, string, *localBuildInputs) {
	t.Helper()
	b, root, binding := inputTransportFixture(t)
	id := strings.Repeat("e", 64)
	a := Artifact{BuildKey: strings.Repeat("1", 64), BuildInputDigest: strings.Repeat("2", 64), Platform: binding.Platform, Claimant: b.OwnerScope, Generation: 1, Attempt: &MaterializationAttempt{ID: id, Locator: "pandbox-artifact:" + id, EngineID: binding.EngineID, Claimant: b.OwnerScope, Generation: 1}}
	labels := map[string]string{}
	for key, value := range b.ImageLabels {
		labels[key] = value
	}
	labels["io.pandbox.artifact-owner"], labels["io.pandbox.artifact-attempt"] = b.OwnerScope, id
	labels["io.pandbox.artifact-build-key"], labels["io.pandbox.artifact-input"] = a.BuildKey, a.BuildInputDigest
	write := func(name string, value any) {
		t.Helper()
		data, err := json.Marshal(value)
		if err != nil || os.WriteFile(filepath.Join(root, name), data, 0600) != nil {
			t.Fatal("cannot write output fixture")
		}
	}
	write("output-image.json", map[string]any{"Id": "sha256:" + strings.Repeat("d", 64), "Os": "linux", "Architecture": "arm64", "Config": map[string]any{"Labels": labels}})
	write("output-metadata.json", localExporterMetadata{ConfigDigest: "sha256:" + strings.Repeat("d", 64), ManifestDigest: "sha256:" + strings.Repeat("f", 64)})
	if err := os.Rename(b.DockerBinary, b.DockerBinary+"-base"); err != nil {
		t.Fatal(err)
	}
	script := `#!/bin/sh
set -eu
fixture_id=sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd
fixture_alias=pandbox-artifact:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee
fixture_tag=127.0.0.1:5001/pandbox-ci-inputs/42/100/7-0:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee
fixture_digest=127.0.0.1:5001/pandbox-ci-inputs/42/100/7-0@sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff
case "$1 $2" in
 'buildx build')
  printf '%s\n' "$*" >> "$INPUT_FIXTURE/commands"
  metadata=''; tag=''; exporter=''
  while [ "$#" -gt 0 ]; do
   case "$1" in
    --metadata-file) shift; metadata="$1";;
    -t) shift; tag="$1";;
    --output=*) exporter="$1";;
    --load) echo 'unexpected full archive exporter' >&2; exit 97;;
   esac
   shift
  done
  [ "$tag" = "$fixture_tag" ] || { echo 'wrong native exporter tag' >&2; exit 96; }
  [ "$exporter" = '--output=type=image,push=true,registry.insecure=true,oci-mediatypes=true,compression=zstd,compression-level=3' ] || exit 95
  cp "$INPUT_FIXTURE/output-metadata.json" "$metadata"
  exit 0;;
 'pull --platform')
  printf '%s\n' "$*" >> "$INPUT_FIXTURE/commands"
  [ "$3" = linux/arm64 ] && [ "$4" = "$fixture_digest" ] || exit 94
  touch "$INPUT_FIXTURE/output-pulled"
  if [ -f "$INPUT_FIXTURE/fail-pull-once" ]; then
   rm "$INPUT_FIXTURE/fail-pull-once"
   echo 'pull acknowledgement lost' >&2
   exit 1
  fi
  exit 0;;
 'image inspect')
  for reference in "$@"; do :; done
  case "$reference" in pandbox-build-base:*|pandbox-build-prerequisite:*) echo 'No such image' >&2; exit 1;; esac
  if [ "$reference" = "$fixture_alias" ]; then
   printf '%s\n' "$*" >> "$INPUT_FIXTURE/commands"
   [ -f "$INPUT_FIXTURE/output-alias" ] || { echo 'No such image' >&2; exit 1; }
  elif [ "$reference" = "$fixture_digest" ]; then
   printf '%s\n' "$*" >> "$INPUT_FIXTURE/commands"
   [ -f "$INPUT_FIXTURE/output-pulled" ] || { echo 'No such image' >&2; exit 1; }
  elif [ "$reference" != "$fixture_id" ]; then
   exec "$0-base" "$@"
  fi
  if [ "$4" = '{{.Id}}' ]; then printf '%s\n' "$fixture_id"; else cat "$INPUT_FIXTURE/output-image.json"; fi
  exit 0;;
 'image tag')
  if [ "$3" = "$fixture_id" ] && [ "$4" = "$fixture_alias" ]; then
   printf '%s\n' "$*" >> "$INPUT_FIXTURE/commands"
   touch "$INPUT_FIXTURE/output-alias"
   if [ -f "$INPUT_FIXTURE/fail-tag-once" ]; then
    rm "$INPUT_FIXTURE/fail-tag-once"
    echo 'tag acknowledgement lost' >&2
    exit 1
   fi
   exit 0
  fi;;
 'image rm')
  if [ "$3" = "$fixture_digest" ]; then
   printf '%s\n' "$*" >> "$INPUT_FIXTURE/commands"
   rm -f "$INPUT_FIXTURE/output-pulled"
   exit 0
  elif [ "$3" = "$fixture_alias" ]; then
   printf '%s\n' "$*" >> "$INPUT_FIXTURE/commands"
   rm -f "$INPUT_FIXTURE/output-alias"
   exit 0
  fi;;
esac
exec "$0-base" "$@"
`
	if err := os.WriteFile(b.DockerBinary, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	return b, a, root, binding
}

func outputAttemptSink(t *testing.T, saved **MaterializationAttempt) materializationSink {
	t.Helper()
	return func(attempt *MaterializationAttempt) error {
		if attempt.Candidate != nil && (attempt.Output == nil || *saved == nil || (*saved).Output == nil) {
			return errors.New("candidate preceded durable exporter receipt")
		}
		data, err := json.Marshal(attempt)
		if err != nil {
			return err
		}
		return json.Unmarshal(data, saved)
	}
}

func TestOwnedLocalOutputImportsImmutableDigestWithExistingAttempt(t *testing.T) {
	b, a, root, binding := outputTransportFixture(t)
	var saved *MaterializationAttempt
	ctx := context.WithValue(t.Context(), materializationSinkKey{}, outputAttemptSink(t, &saved))
	local, err := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: t.TempDir(), Arguments: nil})
	if err != nil || local.Validate() != nil || saved == nil || saved.Output == nil || saved.Candidate == nil || local.EngineID != binding.EngineID {
		t.Fatalf("local import failed or lost existing attempt: local=%+v saved=%+v err=%v", local, saved, err)
	}
	commands, _ := os.ReadFile(filepath.Join(root, "commands"))
	if strings.Count(string(commands), "buildx build ") != 1 || strings.Count(string(commands), "pull --platform ") != 1 || strings.Contains(string(commands), "--load") || strings.Contains(string(commands), "image rm -f") || !strings.Contains(string(commands), "image rm "+binding.Repository+"@sha256:") {
		t.Fatalf("wrong native export/import/cleanup contract: %s", commands)
	}
}

func TestOwnedLocalOutputLostPullReplyRecoversWithoutAnotherSolve(t *testing.T) {
	b, a, root, _ := outputTransportFixture(t)
	if err := os.WriteFile(filepath.Join(root, "fail-pull-once"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	var saved *MaterializationAttempt
	ctx := context.WithValue(t.Context(), materializationSinkKey{}, outputAttemptSink(t, &saved))
	if _, err := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: t.TempDir(), Arguments: nil}); err == nil || saved == nil || saved.Output == nil || saved.Candidate != nil {
		t.Fatalf("uncertain Pull lost its existing receipt: %+v %v", saved, err)
	}
	a.Attempt = saved
	a.Status = ArtifactFailed
	if err := b.cleanupUnpublishedAttempt(ctx, a); err == nil {
		t.Fatal("pending import was declared cleaned")
	}
	a.Generation++
	next, err := prepareMaterializationAttempt(ctx, b, a)
	if err != nil || next.ID != saved.ID || next.Output == nil {
		t.Fatalf("recovery replaced the existing attempt: %+v %v", next, err)
	}
	a.Attempt = next
	local, err := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: t.TempDir(), Arguments: nil})
	if err != nil || local.Validate() != nil || saved.Candidate == nil {
		t.Fatalf("immutable Pull continuation failed: %+v %v", local, err)
	}
	commands, _ := os.ReadFile(filepath.Join(root, "commands"))
	if strings.Count(string(commands), "buildx build ") != 1 || strings.Count(string(commands), "pull --platform ") != 2 {
		t.Fatalf("recovery dispatched another Solve or mutable Pull: %s", commands)
	}
}

func TestOwnedLocalOutputCancellationRetainsReceiptBeforeImport(t *testing.T) {
	b, a, root, _ := outputTransportFixture(t)
	var saved *MaterializationAttempt
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	save := outputAttemptSink(t, &saved)
	ctx = context.WithValue(ctx, materializationSinkKey{}, materializationSink(func(attempt *MaterializationAttempt) error {
		if err := save(attempt); err != nil {
			return err
		}
		if attempt.Output != nil {
			cancel()
		}
		return nil
	}))
	if _, err := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: t.TempDir(), Arguments: nil}); !errors.Is(err, context.Canceled) || saved == nil || saved.Output == nil || saved.Candidate != nil {
		t.Fatalf("cancellation lost exporter receipt: %+v %v", saved, err)
	}
	a.Attempt = saved
	ctx = context.WithValue(t.Context(), materializationSinkKey{}, outputAttemptSink(t, &saved))
	if _, err := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: t.TempDir(), Arguments: nil}); err != nil {
		t.Fatal(err)
	}
	commands, _ := os.ReadFile(filepath.Join(root, "commands"))
	if strings.Count(string(commands), "buildx build ") != 1 || strings.Count(string(commands), "pull --platform ") != 1 {
		t.Fatalf("cancel/recovery repeated Solve: %s", commands)
	}
}

func TestOwnedLocalOutputLostTagReplyUsesAlreadyImportedCandidate(t *testing.T) {
	b, a, root, _ := outputTransportFixture(t)
	if err := os.WriteFile(filepath.Join(root, "fail-tag-once"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	var saved *MaterializationAttempt
	ctx := context.WithValue(t.Context(), materializationSinkKey{}, outputAttemptSink(t, &saved))
	if _, err := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: t.TempDir(), Arguments: nil}); err == nil || saved == nil || saved.Output == nil || saved.Candidate != nil {
		t.Fatalf("uncertain Tag lost its existing receipt: %+v %v", saved, err)
	}
	a.Attempt = saved
	if _, err := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: t.TempDir(), Arguments: nil}); err != nil || saved.Candidate == nil {
		t.Fatalf("existing imported candidate not recovered: %+v %v", saved, err)
	}
	commands, _ := os.ReadFile(filepath.Join(root, "commands"))
	if strings.Count(string(commands), "buildx build ") != 1 || strings.Count(string(commands), "pull --platform ") != 1 || strings.Count(string(commands), "image tag sha256:") != 1 {
		t.Fatalf("lost Tag ACK repeated Solve/Pull/Tag: %s", commands)
	}
}

func TestOwnedLocalOutputRefusesImportWithoutDurableReceipt(t *testing.T) {
	b, a, root, _ := outputTransportFixture(t)
	refused := errors.New("receipt write not acknowledged")
	ctx := context.WithValue(t.Context(), materializationSinkKey{}, materializationSink(func(attempt *MaterializationAttempt) error {
		if attempt.Output != nil {
			return refused
		}
		return nil
	}))
	if _, err := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: t.TempDir(), Arguments: nil}); !errors.Is(err, refused) {
		t.Fatalf("unconfirmed receipt accepted: %v", err)
	}
	commands, _ := os.ReadFile(filepath.Join(root, "commands"))
	if strings.Contains(string(commands), "pull --platform ") || strings.Contains(string(commands), "image tag sha256:") {
		t.Fatalf("import dispatched without durable receipt: %s", commands)
	}
}

func TestOwnedLocalOutputRejectsMalformedMetadataAndForeignImportedImage(t *testing.T) {
	for _, scenario := range []string{"invalid digest", "foreign labels", "wrong platform", "wrong config digest", "changed registry"} {
		t.Run(scenario, func(t *testing.T) {
			b, a, root, _ := outputTransportFixture(t)
			name := "output-image.json"
			if scenario == "invalid digest" || scenario == "wrong config digest" {
				name = "output-metadata.json"
			}
			data, _ := os.ReadFile(filepath.Join(root, name))
			var value map[string]any
			if err := json.Unmarshal(data, &value); err != nil {
				t.Fatal(err)
			}
			switch scenario {
			case "invalid digest":
				value["containerimage.digest"] = "latest"
			case "foreign labels":
				value["Config"].(map[string]any)["Labels"].(map[string]any)["io.pandbox.resource.owner"] = "other"
			case "wrong platform":
				value["Architecture"] = "amd64"
			case "wrong config digest":
				value["containerimage.config.digest"] = "sha256:" + strings.Repeat("c", 64)
			}
			data, _ = json.Marshal(value)
			if err := os.WriteFile(filepath.Join(root, name), data, 0600); err != nil {
				t.Fatal(err)
			}
			var saved *MaterializationAttempt
			save := outputAttemptSink(t, &saved)
			ctx := context.WithValue(t.Context(), materializationSinkKey{}, materializationSink(func(attempt *MaterializationAttempt) error {
				if err := save(attempt); err != nil {
					return err
				}
				if scenario == "changed registry" && attempt.Output != nil {
					return os.WriteFile(filepath.Join(root, "registry.json"), []byte(`{"Id":"changed"}`), 0600)
				}
				return nil
			}))
			if _, err := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: t.TempDir(), Arguments: nil}); err == nil || (saved != nil && saved.Candidate != nil) {
				t.Fatalf("invalid output accepted: saved=%+v err=%v", saved, err)
			}
			commands, _ := os.ReadFile(filepath.Join(root, "commands"))
			if strings.Contains(string(commands), "image tag sha256:") || strings.Contains(string(commands), "image rm ") {
				t.Fatalf("foreign/invalid import tagged or cleaned: %s", commands)
			}
			if (scenario == "invalid digest" || scenario == "changed registry") && strings.Contains(string(commands), "pull --platform ") {
				t.Fatalf("untrusted metadata/transport reached Pull: %s", commands)
			}
		})
	}
}

func TestOwnedLocalOutputReceiptUsesExistingBSONAttempt(t *testing.T) {
	metadata := localExporterMetadata{ConfigDigest: "sha256:" + strings.Repeat("d", 64), ManifestDigest: "sha256:" + strings.Repeat("f", 64), Descriptor: &localImageDescriptor{Digest: "sha256:" + strings.Repeat("f", 64), MediaType: "application/vnd.oci.image.manifest.v1+json", Annotations: map[string]string{"config.digest": "sha256:" + strings.Repeat("d", 64), "untrusted": "not retained"}}}
	data, _ := json.Marshal(metadata)
	output, err := newMaterializationOutput("127.0.0.1:5001/pandbox-ci-inputs/42/100/7-0", data)
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := output.Metadata.Descriptor.Annotations["untrusted"]; exists {
		t.Fatal("arbitrary exporter metadata persisted")
	}
	a := MaterializationAttempt{ID: strings.Repeat("e", 64), Dispatched: true, Finished: true, Output: output}
	encoded, err := bson.Marshal(a)
	var restored MaterializationAttempt
	if err != nil || bson.Unmarshal(encoded, &restored) != nil || restored.Output == nil || restored.Output.Repository != output.Repository || restored.Output.Metadata.ConfigDigest != metadata.ConfigDigest || restored.Output.Metadata.ManifestDigest != metadata.ManifestDigest || restored.Output.Metadata.Descriptor.Digest != metadata.Descriptor.Digest {
		t.Fatalf("existing durable attempt lost exporter identity: %+v %v", restored, err)
	}
}

func TestOwnedLocalOutputFailureAfterCandidateCleansExactDigestAndLocator(t *testing.T) {
	b, a, root, binding := outputTransportFixture(t)
	var saved *MaterializationAttempt
	ctx := context.WithValue(t.Context(), materializationSinkKey{}, outputAttemptSink(t, &saved))
	refused := errors.New("publication observation failed after candidate")
	ctx = context.WithValue(ctx, progressContextKey{}, buildProgressSink(func(string) error {
		if saved != nil && saved.Candidate != nil {
			return refused
		}
		return nil
	}))
	if _, err := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: t.TempDir(), Arguments: nil}); !errors.Is(err, refused) || saved == nil || saved.Candidate == nil || saved.Output == nil {
		t.Fatalf("post-candidate failure not preserved: %+v %v", saved, err)
	}
	a.Attempt, a.Status = saved, ArtifactReady
	if err := b.cleanupUnpublishedAttempt(t.Context(), a); err == nil {
		t.Fatal("published artifact authorized destructive cleanup")
	}
	a.Status = ArtifactFailed
	if err := b.cleanupUnpublishedAttempt(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	if err := b.cleanupUnpublishedAttempt(t.Context(), a); err != nil {
		t.Fatalf("exact cleanup is not idempotent: %v", err)
	}
	commands, _ := os.ReadFile(filepath.Join(root, "commands"))
	if strings.Count(string(commands), "image rm "+binding.Repository+"@sha256:") != 1 || strings.Count(string(commands), "image rm "+saved.Locator) != 1 || strings.Contains(string(commands), "image rm -f") || strings.Contains(string(commands), "image rm sha256:") {
		t.Fatalf("cleanup did not retire only exact disposable references: %s", commands)
	}
}
