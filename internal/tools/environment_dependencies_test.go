package tools

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/koltsovdev/pandbox/internal/environment"
)

func TestWorkspaceDependencyIdentity(t *testing.T) {
	input := MiseFrozenInput{Config: []byte("[tools]\n"), Lock: []byte("locked"), DependencyLocks: map[string][]byte{"a": []byte("a"), "b": []byte("b")}}
	prerequisite := "registry/prerequisites@sha256:" + strings.Repeat("a", 64)
	installation := []byte(`[{"id":"go-native-workflow","backend":"core:go","version":"1.19.13"}]`)
	key := func(platform, base, installer string, frozen MiseFrozenInput, metadata []byte, goPrerequisites string) string {
		t.Helper()
		result, err := workspaceDependencyKey(platform, base, installer, frozen, metadata, goPrerequisites)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	original := key("linux/amd64", prerequisite, "mise:pinned", input, installation, "1")
	reordered := input
	reordered.DependencyLocks = map[string][]byte{"b": []byte("b"), "a": []byte("a")}
	if key("linux/amd64", prerequisite, "mise:pinned", reordered, installation, "1") != original {
		t.Fatal("map insertion order changed dependency identity")
	}
	for _, tc := range []struct {
		name, platform, base, installer, goPrerequisites string
		mutate                                           func(*MiseFrozenInput)
	}{
		{name: "platform", platform: "linux/arm64"},
		{name: "base ABI", base: "registry/prerequisites@sha256:" + strings.Repeat("b", 64)},
		{name: "installer", installer: "mise:changed"},
		{name: "native prerequisites", goPrerequisites: "0"},
		{name: "version", mutate: func(i *MiseFrozenInput) { i.Config = []byte("different exact version") }},
		{name: "integrity", mutate: func(i *MiseFrozenInput) { i.Lock = []byte("changed integrity") }},
		{name: "browser lock", mutate: func(i *MiseFrozenInput) { i.BrowserLock = []byte("changed browser bytes") }},
		{name: "package lock", mutate: func(i *MiseFrozenInput) { i.DependencyLocks = map[string][]byte{"a": []byte("different")} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next := input
			if tc.mutate != nil {
				tc.mutate(&next)
			}
			if tc.platform == "" {
				tc.platform = "linux/amd64"
			}
			if tc.base == "" {
				tc.base = prerequisite
			}
			if tc.installer == "" {
				tc.installer = "mise:pinned"
			}
			if tc.goPrerequisites == "" {
				tc.goPrerequisites = "1"
			}
			if key(tc.platform, tc.base, tc.installer, next, installation, tc.goPrerequisites) == original {
				t.Fatal("changed dependency reused stale identity")
			}
		})
	}
	// Current activation belongs to the complete build contract, never the
	// distribution identity. A failing current verification must still run.
	contract := WorkspaceBuildContract()
	previous := workspaceActivation
	workspaceActivation = append(append([]byte(nil), previous...), []byte("\nthrow new Error('current mutation');")...)
	t.Cleanup(func() { workspaceActivation = previous })
	if WorkspaceBuildContract() == contract {
		t.Fatal("current activation was omitted from final identity")
	}
	if key("linux/amd64", prerequisite, "mise:pinned", input, installation, "1") != original {
		t.Fatal("activation reinstalled unchanged distributions")
	}
}

func TestWorkspacePrerequisiteRequiresImmutableReference(t *testing.T) {
	image := "sha256:" + strings.Repeat("c", 64)
	for _, tc := range []struct {
		name, base string
		wantErr    bool
	}{
		{name: "missing independent prerequisites", wantErr: true},
		{name: "local source prerequisite", base: "sha256:" + strings.Repeat("a", 64)},
		{name: "published immutable prerequisites", base: "registry/prerequisites@sha256:" + strings.Repeat("d", 64)},
		{name: "mutable tag", base: "registry/prerequisites:latest", wantErr: true},
		{name: "malformed digest", base: "registry/prerequisites@sha256:bad", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, _ := json.Marshal(map[string]string{"io.pandbox.dependencies.base": tc.base, "io.pandbox.runtime.protocol": "current", "io.pandbox.runtime.contract": "contract"})
			actual, err := parseWorkspaceBaseMetadata(image, data)
			if (err != nil) != tc.wantErr {
				t.Fatalf("result=%+v err=%v", actual, err)
			}
			if !tc.wantErr && tc.base == "" && actual.Prerequisite != image {
				t.Fatal("combined build lost frozen identity")
			}
		})
	}
	for _, data := range []string{"invalid", `{}`, `{"io.pandbox.runtime.protocol":"current"}`} {
		if _, err := parseWorkspaceBaseMetadata(image, []byte(data)); err == nil {
			t.Fatal("incomplete base accepted")
		}
	}
}

func TestWorkspaceDependencyMetadataHasNoReadiness(t *testing.T) {
	resolution := &environment.Resolution{Tools: []environment.Tool{{ID: "go", Version: "1.19.13", Backend: "core:go"}}}
	data, err := workspaceInstallationInputs(resolution)
	if err != nil {
		t.Fatal(err)
	}
	var records []map[string]any
	if err := json.Unmarshal(data, &records); err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 || records[0]["version"] != "1.19.13" || len(records[0]) != 3 {
		t.Fatalf("dependency input contains non-installation data: %s", data)
	}
}

func TestWorkspacePrerequisiteInspectsActualIdentity(t *testing.T) {
	ref := "registry.example/prerequisites@sha256:" + strings.Repeat("b", 64)
	id := "sha256:" + strings.Repeat("c", 64)
	for _, tc := range []struct {
		name, platform, reference, digest string
		wantErr                           bool
	}{
		{"portable input", "linux/amd64", ref, ref, false},
		{"source local input", "linux/amd64", id, "", false},
		{"wrong platform", "linux/arm64", ref, ref, true},
		{"wrong digest", "linux/amd64", ref, ref + "bad", true},
		{"wrong local ID", "linux/amd64", "sha256:" + strings.Repeat("d", 64), "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, _ := json.Marshal(map[string]any{"Id": id, "Os": "linux", "Architecture": "amd64", "RepoDigests": []string{tc.digest}})
			binary := filepath.Join(t.TempDir(), "docker")
			if err := os.WriteFile(binary, []byte("#!/bin/sh\nprintf '%s\\n' '"+string(data)+"'\n"), 0700); err != nil {
				t.Fatal(err)
			}
			actual, err := (BuildxBuilder{DockerBinary: binary}).workspacePrerequisite(t.Context(), tc.reference, tc.platform)
			if (err != nil) != tc.wantErr || !tc.wantErr && actual != id {
				t.Fatalf("image=%s err=%v", actual, err)
			}
		})
	}
}
