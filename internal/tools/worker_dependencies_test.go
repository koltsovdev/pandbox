package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func codexDependencyFixture() Artifact {
	a := Artifact{Tool: "codex", Version: "0.154.0", SourceURL: "https://registry.npmjs.org/@openai/codex/-/codex-0.154.0.tgz", Integrity: "sha512-fixture", Platform: "linux/amd64", RecipeRevision: CurrentRecipeRevision}
	freezeCodexDependencyFixture(&a)
	return a
}
func freezeCodexDependencyFixture(a *Artifact) {
	a.BuildInput = []byte(fmt.Sprintf(`{"packages":{"node_modules/@openai/codex":{"version":%q,"integrity":%q,"resolved":%q}}}`, a.Version, a.Integrity, a.SourceURL))
	a.BuildInputDigest = sha256Hex(a.BuildInput)
}

func TestCodexDependencyIdentitySeparatesCurrentProductAndFrozenInputs(t *testing.T) {
	a := codexDependencyFixture()
	prerequisite := "registry.invalid/prerequisites@sha256:" + strings.Repeat("a", 64)
	original, err := codexDependencyKey(a, prerequisite)
	if err != nil {
		t.Fatal(err)
	}
	changed := a
	changed.BaseImage = "sha256:" + strings.Repeat("b", 64)
	changed.BuildKey = strings.Repeat("c", 64)
	changed.Generation = 19
	changed.Claimant = "new-operation"
	changed.RecipeRevision = "different-current-assembly"
	current, err := codexDependencyKey(changed, prerequisite)
	if err != nil || current != original {
		t.Fatalf("current product invalidated third-party identity: %s %v", current, err)
	}
	for _, tc := range []struct {
		name   string
		mutate func(*Artifact, *string)
	}{
		{"platform", func(a *Artifact, _ *string) { a.Platform = "linux/arm64" }},
		{"prerequisite", func(_ *Artifact, p *string) { *p = "sha256:" + strings.Repeat("b", 64) }},
		{"version", func(a *Artifact, _ *string) { a.Version = "0.155.0"; freezeCodexDependencyFixture(a) }},
		{"integrity", func(a *Artifact, _ *string) { a.Integrity = "sha512-updated"; freezeCodexDependencyFixture(a) }},
		{"source", func(a *Artifact, _ *string) {
			a.SourceURL = "https://registry.npmjs.org/changed.tgz"
			freezeCodexDependencyFixture(a)
		}},
		{"lock", func(a *Artifact, _ *string) {
			a.BuildInput = append([]byte("\n"), a.BuildInput...)
			a.BuildInputDigest = sha256Hex(a.BuildInput)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			candidate, p := a, prerequisite
			tc.mutate(&candidate, &p)
			key, err := codexDependencyKey(candidate, p)
			if err != nil || key == original {
				t.Fatalf("changed frozen input reused key: %s %v", key, err)
			}
		})
	}
	for _, tc := range []struct {
		name   string
		mutate func(*Artifact, *string)
	}{
		{"mutable_parent", func(_ *Artifact, p *string) { *p = "parent:latest" }},
		{"wrong_platform", func(a *Artifact, _ *string) { a.Platform = "linux/s390x" }},
		{"corrupt_lock", func(a *Artifact, _ *string) { a.BuildInput = []byte("corrupt") }},
		{"version_substitution", func(a *Artifact, _ *string) { a.Version = "0.155.0" }},
		{"integrity_substitution", func(a *Artifact, _ *string) { a.Integrity = "sha512-other" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			candidate, p := a, prerequisite
			tc.mutate(&candidate, &p)
			if _, err := codexDependencyKey(candidate, p); err == nil {
				t.Fatal("invalid frozen acquisition accepted")
			}
		})
	}
}

func TestCodexAcquisitionDoesNotCacheCurrentCapabilityEvidence(t *testing.T) {
	directory := t.TempDir()
	if err := materializeBuildContext(context.Background(), directory, codexDependencyFixture()); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(directory, "Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	recipe := string(raw)
	if !strings.HasPrefix(recipe, codexDependencyDockerfile) {
		t.Fatal("dependency key recipe differs from actual acquisition recipe")
	}
	dependency, current := recipe[:len(codexDependencyDockerfile)], recipe[len(codexDependencyDockerfile):]
	for _, forbidden := range []string{"PANDBOX_BUILD_KEY", "PANDBOX_VERIFICATION_ATTEMPT", "FROZEN_BASE_IMAGE", "codex_auth_", "run_probe", "/opt/pandbox/runtime", "LABEL"} {
		if strings.Contains(dependency, forbidden) {
			t.Fatalf("current product leaked into dependency stage: %s", forbidden)
		}
	}
	if strings.Contains(current, "npm ci") || strings.Contains(current, "chown -R") {
		t.Fatal("current assembly repeats acquisition or copies up immutable toolchain ownership")
	}
	// Execute the generated precondition, including its actual quoting: a
	// missing durable attempt must not accidentally count as a fresh proof.
	start := strings.Index(current, "RUN set -eu;")
	end := strings.Index(current, codexCapabilityShellRunner)
	if start < 0 || end <= start {
		t.Fatal("missing current verification precondition")
	}
	precondition := strings.TrimPrefix(current[start:end], "RUN ")
	for _, attempt := range []string{"", "durable-attempt"} {
		command := exec.Command("sh", "-c", precondition)
		command.Env = []string{"PATH=" + os.Getenv("PATH"), "PANDBOX_VERIFICATION_ATTEMPT=" + attempt}
		err := command.Run()
		if (err == nil) != (attempt != "") {
			t.Fatalf("verification freshness precondition attempt=%q error=%v", attempt, err)
		}
	}
	for _, required := range []string{"ARG PANDBOX_VERIFICATION_ATTEMPT", "test -n \"${PANDBOX_VERIFICATION_ATTEMPT}\"", "FROM ${BASE_IMAGE}", "COPY --link --from=dependencies /bundle/codex /bundle/codex", "COPY --chown=1000:1000", "PANDBOX_PROBE_IDENTITY=\"$PANDBOX_BUILD_KEY\"", "run_probe managed_exec", "run_probe plain_tui", "run_probe app_server", "run_probe auth_owner", "run_probe observer", "chown sandbox:sandbox /bundle /bundle/bin /bundle/.pandbox-*.json"} {
		if !strings.Contains(current, required) {
			t.Fatalf("fresh current assembly omitted %q", required)
		}
	}
}

func TestCodexBuildDispatchFencesFreshVerificationByDurableAttempt(t *testing.T) {
	directory := t.TempDir()
	trace := filepath.Join(directory, "dispatches")
	binary := filepath.Join(directory, "docker")
	t.Setenv("PANDBOX_TEST_CODEX_DISPATCH", trace)
	prerequisite := "sha256:" + strings.Repeat("a", 64)
	script := `#!/bin/sh
case "$1 $2" in
 'image inspect')
  case "$*" in
   *Config.Labels*) printf '%s\n' '{"io.pandbox.dependencies.base":"PREREQUISITE","io.pandbox.runtime.protocol":"pandbox.runtime.v1","io.pandbox.runtime.contract":"current"}';;
   *pandbox-artifact:*) exit 1;;
   *) printf '%s\n' '{"Id":"PREREQUISITE","Os":"linux","Architecture":"amd64"}';;
  esac;;
 'buildx inspect') printf 'Driver: docker\n';;
 'buildx build') printf '%s\n' "$*" >>"$PANDBOX_TEST_CODEX_DISPATCH"; printf 'ERROR: failed to solve: controlled fixture failure\n' >&2; exit 1;;
 'info --format') printf '%s\n' '{"ID":"fixture-engine","OSType":"linux","Architecture":"amd64"}';;
 *) exit 0;;
esac
`
	if err := os.WriteFile(binary, []byte(strings.ReplaceAll(script, "PREREQUISITE", prerequisite)), 0700); err != nil {
		t.Fatal(err)
	}
	a := codexDependencyFixture()
	a.BuildKey = strings.Repeat("b", 64)
	a.BaseImage = "sha256:" + strings.Repeat("c", 64)
	a.Claimant = "fixture-owner"
	b := BuildxBuilder{DockerBinary: binary, OwnerScope: a.Claimant}
	for generation := int64(1); generation <= 2; generation++ {
		a.Generation = generation
		if _, _, err := b.Build(context.Background(), a); err == nil {
			t.Fatal("controlled build failure hidden")
		}
		data, err := os.ReadFile(trace)
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		if len(lines) != int(generation) || !strings.Contains(lines[len(lines)-1], "PANDBOX_VERIFICATION_ATTEMPT="+buildAttemptIdentity(a)) || !strings.Contains(lines[len(lines)-1], "PANDBOX_BUILD_KEY="+a.BuildKey) {
			t.Fatalf("incorrect verification attempt/semantic identity: %s", data)
		}
	}
	// Unknown delivery outcome enters ordinary readback, not a new verification
	// attempt or cached Buildx dispatch under another operation identity.
	id := buildAttemptIdentity(a)
	a.Attempt = &MaterializationAttempt{ID: id, EngineID: "fixture-engine", Generation: a.Generation, Claimant: a.Claimant, Locator: "pandbox-artifact:" + id, Dispatched: true}
	if _, _, err := b.Build(context.Background(), a); err == nil {
		t.Fatal("unknown candidate unexpectedly recovered")
	}
	data, err := os.ReadFile(trace)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(data), "\n") != 2 {
		t.Fatalf("unknown materialization replayed: %s", data)
	}
}

func TestCodexPackageMetadataIsCanonicalWithoutRewritingFrozenInputs(t *testing.T) {
	a := codexDependencyFixture()
	var packageJSON struct {
		Name, Version string
		Private       bool
		Dependencies  map[string]string
	}
	if err := json.Unmarshal(codexPackageJSON(a.Version), &packageJSON); err != nil {
		t.Fatal(err)
	}
	if packageJSON.Name != "pandbox-codex-bundle" || packageJSON.Version != "0.0.0" || !packageJSON.Private || packageJSON.Dependencies["@openai/codex"] != a.Version {
		t.Fatalf("invalid canonical package: %+v", packageJSON)
	}
	// A previously accepted lock remains byte-identical, including its original
	// root metadata. Canonical generation changes future freezes only.
	a.BuildInput = []byte(strings.Replace(string(a.BuildInput), `{`, `{"name":"pandbox-tool-input-previous-directory",`, 1))
	a.BuildInputDigest = sha256Hex(a.BuildInput)
	directory := t.TempDir()
	if err := materializeBuildContext(context.Background(), directory, a); err != nil {
		t.Fatal(err)
	}
	locked, err := os.ReadFile(filepath.Join(directory, "package-lock.json"))
	if err != nil || string(locked) != string(a.BuildInput) {
		t.Fatalf("accepted lock was rewritten: %s %v", locked, err)
	}
	generated, err := os.ReadFile(filepath.Join(directory, "package.json"))
	if err != nil || string(generated) != string(codexPackageJSON(a.Version)) {
		t.Fatalf("freeze/build package metadata diverged: %s %v", generated, err)
	}
}
