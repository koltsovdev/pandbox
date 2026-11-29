//go:build toolintegration

package tools

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"maps"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func testWorkspaceRuntimeIdentityOnDocker(t *testing.T, base string) {
	ctx, stop := context.WithTimeout(t.Context(), 2*time.Minute)
	defer stop()
	t.Setenv("BUILDX_CONFIG", t.TempDir())
	labels := map[string]string{}
	if raw := os.Getenv("PANDBOX_RESOURCE_LABELS"); raw != "" {
		if err := json.Unmarshal([]byte(raw), &labels); err != nil {
			t.Fatal(err)
		}
	}
	builder := BuildxBuilder{Builder: "default", OwnerScope: "runtime-proof-" + t.TempDir(), ImageLabels: labels}
	inCI := os.Getenv("CI_JOB_ID") != ""
	binding, err := builder.localInputTransport()
	if err != nil {
		t.Fatal(err)
	}
	if inCI && binding == nil {
		t.Fatal("workspace runtime proof requires the named, job-owned CI builder")
	}
	engine, err := builder.engineIdentity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	original, err := ResolveLocalImage(ctx, "docker", base)
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := workspaceBaseMetadata(ctx, "docker", original)
	if err != nil {
		t.Fatal(err)
	}
	probe := func(t *testing.T, id string) string {
		t.Helper()
		bounded, cancel := context.WithTimeout(ctx, workspaceRuntimeProbeTimeout)
		defer cancel()
		identity, err := builder.probeWorkspaceRuntime(bounded, engine.Platform, id)
		if err != nil {
			t.Fatal(err)
		}
		return identity
	}
	realBase := probe(t, original)
	t.Run("default_route", func(t *testing.T) {
		if inCI {
			t.Skip("CI Docker boundary blocks the embedded driver's /grpc endpoint. The native Docker proof runs at owner acceptance.")
		}
		if binding != nil {
			t.Setenv("DOCKER_CONFIG", t.TempDir())
			if got := probe(t, original); got != realBase {
				t.Fatalf("named context and default Docker export disagree on the release base: %s != %s", realBase, got)
			}
		}
	})
	fixtureLabels := maps.Clone(labels)
	fixtureLabels["io.pandbox.dependencies.base"] = metadata.Prerequisite
	fixtureLabels["io.pandbox.runtime.protocol"] = metadata.Protocol
	fixtureLabels["io.pandbox.runtime.contract"] = metadata.Contract

	files := runtimeTarFixture()
	reference, err := hashWorkspaceRuntimeTar(bytes.NewReader(encodeRuntimeTar(t, files)), engine.Platform, metadata)
	if err != nil {
		t.Fatal(err)
	}
	for _, scenario := range []string{"baseline", "xattr", "owner", "setuid", "mtime", "unrelated_file", "revision_label"} {
		t.Run(scenario, func(t *testing.T) {
			entries := slices.Clone(files)
			imageLabels := maps.Clone(fixtureLabels)
			switch scenario {
			case "xattr":
				entries[1].PAXRecords = map[string]string{"SCHILY.xattr.user.pandbox-runtime-proof": "\xff\x00fixture"}
			case "owner":
				entries[1].Uid, entries[1].Gid = 1001, 1002
			case "setuid":
				entries[1].Mode |= 04000
			case "mtime":
				entries[1].ModTime = time.Unix(12345, 0)
			case "revision_label":
				imageLabels["org.opencontainers.image.revision"] = "fixture-new-revision"
			}
			archive := encodeRuntimeTar(t, entries)
			want, err := hashWorkspaceRuntimeTar(bytes.NewReader(archive), engine.Platform, metadata)
			changed := scenario == "xattr" || scenario == "owner" || scenario == "setuid"
			if err != nil || (want != reference) != changed {
				t.Fatalf("invalid Docker fixture expectation: identity=%s baseline=%s err=%v", want, reference, err)
			}
			if scenario == "unrelated_file" {
				archive = encodeRuntimeTar(t, append(entries, runtimeTarFile{Header: tar.Header{Name: "opt/pandbox/unrelated", Mode: 0644}, body: "outside runtime"}))
			}
			// Import the known filesystem directly so the source xattrs are
			// independent of the COPY/export path under test.
			alias := "pandbox-runtime-proof:" + strings.ToLower(rand.Text())
			t.Cleanup(func() {
				cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_, _ = runOwnedCommand(cleanup, exec.Command("docker", "image", "rm", alias))
			})
			args := []string{"image", "import", "--platform", engine.Platform}
			for _, key := range slices.Sorted(maps.Keys(imageLabels)) {
				args = append(args, "--change", "LABEL "+key+"="+strconv.Quote(imageLabels[key]))
			}
			command := exec.Command("docker", append(args, "-", alias)...)
			command.Stdin = bytes.NewReader(archive)
			if out, err := runOwnedCommand(ctx, command); err != nil {
				t.Fatalf("import known filesystem: %v %s", err, out)
			}
			id, err := ResolveLocalImage(ctx, "docker", alias)
			if err != nil {
				t.Fatal(err)
			}
			if got := probe(t, id); got != want {
				t.Fatalf("workspace tar export changed copied metadata: %s != %s", got, want)
			}
		})
	}
}
