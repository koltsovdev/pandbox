//go:build toolintegration

package tools

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
)

// Production materialization runs inside the worker test container against the
// shared Engine. The optional CI input transport publishes only explicit local
// inputs into the invoking owner's registry; public Docker-driver runs do not.
func TestLocalArtifactMaterializationAndOwnerIsolation(t *testing.T) {
	base := os.Getenv("PANDBOX_TEST_SANDBOX_IMAGE")
	if base == "" {
		t.Skip("isolated Docker integration fixture required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	run := func(args ...string) string {
		t.Helper()
		out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
		if err != nil {
			t.Fatalf("docker %v: %v: %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	t.Setenv("BUILDX_CONFIG", t.TempDir())
	labels := map[string]string{}
	if raw := os.Getenv("PANDBOX_RESOURCE_LABELS"); raw != "" {
		if err := json.Unmarshal([]byte(raw), &labels); err != nil {
			t.Fatal(err)
		}
	}
	realDocker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal(err)
	}
	clientDir := t.TempDir()
	invocationLog := filepath.Join(clientDir, "build-dispatches")
	dockerClient := filepath.Join(clientDir, "docker")
	quote := func(value string) string { return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'" }
	script := "#!/bin/sh\nif [ \"$1\" = buildx ] && [ \"$2\" = build ]; then printf 'dispatch\\n' >>" + quote(invocationLog) + "; fi\nexec " + quote(realDocker) + " \"$@\"\n"
	if err := os.WriteFile(dockerClient, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	builder := BuildxBuilder{OwnerScope: fmt.Sprintf("local-materialization-%d", time.Now().UnixNano()), ImageLabels: labels, DockerBinary: dockerClient}
	if err := builder.Preflight(ctx); err != nil {
		t.Fatal(err)
	}
	t.Run("source-installer local parent transport", func(t *testing.T) { testSourceInstallerParentTransport(t, ctx, builder) })
	engine, err := builder.engineIdentity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	if err := os.WriteFile(filepath.Join(directory, "Dockerfile"), []byte("FROM "+base+"\nCMD [\"/bin/sh\",\"-c\",\"printf local-materialization-ok\"]\n"), 0600); err != nil {
		t.Fatal(err)
	}
	a := Artifact{BuildKey: strings.Repeat("a", 64), BuildInputDigest: strings.Repeat("b", 64), Platform: engine.Platform, Claimant: builder.OwnerScope, Generation: 1}
	var saved *MaterializationAttempt
	builds := 0
	failedCandidateReply := errors.New("fixture crash after load before publication")
	loading := context.WithValue(ctx, materializationSinkKey{}, materializationSink(func(candidate *MaterializationAttempt) error {
		copyAttempt := *candidate
		if candidate.Candidate != nil {
			copyImage := *candidate.Candidate
			copyAttempt.Candidate = &copyImage
		}
		saved = &copyAttempt
		if candidate.Candidate != nil {
			return failedCandidateReply
		}
		if candidate.Dispatched && !candidate.Finished {
			builds++
		}
		return nil
	}))
	local, err := builder.materializeLocal(loading, LocalMaterializationRecipe{Artifact: a, Directory: directory, Arguments: []string{"--platform", a.Platform}, Inputs: []string{base}})
	if !errors.Is(err, failedCandidateReply) || local.Validate() != nil || saved == nil || saved.Candidate == nil || !saved.Dispatched {
		t.Fatalf("loaded candidate not recoverable: %+v %+v %v", local, saved, err)
	}
	ownLocator := saved.Locator
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		_ = exec.CommandContext(cleanup, "docker", "image", "rm", ownLocator).Run()
	})
	a.Attempt = saved
	// Model missed deferred cleanup with real tags of existing production inputs.
	a.BaseImage = run("image", "inspect", "--format", "{{.Id}}", base)
	metadata, err := workspaceBaseMetadata(ctx, "docker", a.BaseImage)
	if err != nil {
		t.Fatal(err)
	}
	prerequisite, err := builder.workspacePrerequisite(ctx, metadata.Prerequisite, a.Platform)
	if err != nil {
		t.Fatal(err)
	}
	baseAlias := "pandbox-build-base:" + saved.ID[:32]
	prerequisiteAlias := "pandbox-build-prerequisite:" + saved.ID[:32]
	for _, alias := range []string{baseAlias, prerequisiteAlias} {
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_ = exec.CommandContext(cleanup, "docker", "image", "rm", alias).Run()
		})
	}
	run("image", "tag", a.BaseImage, baseAlias)
	run("image", "tag", prerequisite, prerequisiteAlias)
	recovered, err := builder.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: directory, Arguments: []string{"--platform", a.Platform}, Inputs: []string{base}})
	if err != nil || recovered != local || builds != 1 {
		t.Fatalf("recovery rebound or redispatched: %+v builds=%d %v", recovered, builds, err)
	}
	assertAliasAbsent := func(alias string) {
		t.Helper()
		out, err := exec.CommandContext(ctx, "docker", "image", "inspect", alias).CombinedOutput()
		if err == nil || !strings.Contains(strings.ToLower(string(out)), "no such image") {
			t.Fatalf("temporary alias remains or inspection is uncertain: %s: %s %v", alias, out, err)
		}
	}
	assertAliasAbsent(baseAlias)
	assertAliasAbsent(prerequisiteAlias)
	if got := run("image", "inspect", "--format", "{{.Id}}", metadata.Prerequisite); got != prerequisite {
		t.Fatal("shared prerequisite changed")
	}
	// Repeat failed-attempt recovery without a candidate or base alias.
	failedAliases := a
	failedAliases.Status = ArtifactFailed
	failedAttempt := *saved
	failedAttempt.ID = sha256Hex([]byte(saved.ID + "failed-alias-recovery"))
	failedAttempt.Locator = "pandbox-artifact:" + failedAttempt.ID
	failedAttempt.Candidate = nil
	failedAttempt.Output = nil
	failedAttempt.Finished = true
	failedAliases.Attempt = &failedAttempt
	failedAlias := "pandbox-build-prerequisite:" + failedAttempt.ID[:32]
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		_ = exec.CommandContext(cleanup, "docker", "image", "rm", failedAlias).Run()
	})
	run("image", "tag", prerequisite, failedAlias)
	for range 2 {
		if err := builder.cleanupUnpublishedAttempt(ctx, failedAliases); err != nil {
			t.Fatal(err)
		}
	}
	assertAliasAbsent(failedAlias)
	calls, err := os.ReadFile(invocationLog)
	if err != nil || strings.Count(string(calls), "dispatch\n") != 1 {
		t.Fatalf("recovery dispatched another actual Buildx build: %q %v", calls, err)
	}
	// The consumer uses the exact ID even when the attempt's mutable locator is
	// moved. Recovery rejects the changed locator instead of accepting its image.
	run("tag", base, ownLocator)
	if err := builder.InspectLocalImage(ctx, local); err != nil {
		t.Fatalf("frozen identity depended on locator: %v", err)
	}
	if _, err := builder.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: directory, Arguments: nil}); err == nil {
		t.Fatal("changed locator accepted as the prior candidate")
	}
	// Engine identity is checked before image lookup. Do not change the daemon.
	wrongEngine := local
	wrongEngine.EngineID = "another-engine"
	if err := builder.InspectLocalImage(ctx, wrongEngine); err == nil {
		t.Fatal("foreign Engine accepted")
	}
	missing := local
	missing.ImageID = "sha256:" + strings.Repeat("f", 64)
	if err := builder.InspectLocalImage(ctx, missing); err == nil {
		t.Fatal("missing frozen image accepted")
	}
	name := fmt.Sprintf("pandbox-local-consumer-%d", time.Now().UnixNano())
	args := appendDockerLabels([]string{"create", "--pull=never", "--name", name}, labels)
	args = append(args, local.ImageID)
	id := run(args...)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		_ = exec.CommandContext(cleanup, "docker", "rm", "-fv", id).Run()
	})
	if run("inspect", "--format", "{{.Image}}", id) != local.ImageID {
		t.Fatal("consumer did not retain exact local image")
	}
	if output := run("start", "-a", id); output != "local-materialization-ok" {
		t.Fatalf("local consumer output: %q", output)
	}
	other := builder
	other.OwnerScope += "-neighbor"
	neighborArtifact := a
	neighborArtifact.Attempt = nil
	neighborArtifact.Claimant = other.OwnerScope
	neighbor, err := other.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: neighborArtifact, Directory: directory, Arguments: []string{"--platform", a.Platform}, Inputs: []string{base}})
	if err != nil {
		t.Fatal(err)
	}
	neighborLocator := "pandbox-artifact:" + buildAttemptIdentity(neighborArtifact)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		_ = exec.CommandContext(cleanup, "docker", "image", "rm", neighborLocator).Run()
	})
	if neighbor == local {
		t.Fatal("different owners shared the materialization identity")
	}
	run("image", "rm", ownLocator)
	if err := other.InspectLocalImage(ctx, neighbor); err != nil {
		t.Fatalf("own alias cleanup affected neighbor: %v", err)
	}
	if err := builder.InspectLocalImage(ctx, local); err != nil {
		t.Fatalf("alias cleanup deleted accepted image: %v", err)
	}

	t.Run("completed_dependency_failure_rebuilds_after_recovery", func(t *testing.T) {
		// Exercise a real BuildKit HTTP source failure on the shared Engine. The
		// endpoint and recipe remain identical when the controlled dependency recovers.
		provider := fmt.Sprintf("pandbox-local-source-%d", time.Now().UnixNano())
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_ = exec.CommandContext(cleanup, "docker", "rm", "-fv", provider).Run()
		})
		server := `const http=require('http'),fs=require('fs');http.createServer((q,r)=>{const ready=fs.existsSync('/tmp/recovered');r.writeHead(ready?200:503);r.end(ready?'recovered immutable fixture':'temporarily unavailable');}).listen(8080,'0.0.0.0');`
		sourceArgs := appendDockerLabels([]string{"run", "-d", "--pull=never", "--name", provider, "--memory", "128m", "--cpus", "0.25", "--user", "root", "-p", "127.0.0.1::8080", "--entrypoint", "/usr/local/bin/node"}, labels)
		run(append(sourceArgs, base, "-e", server)...)
		port := run("inspect", "--format", `{{(index (index .NetworkSettings.Ports "8080/tcp") 0).HostPort}}`, provider)
		probeCtx, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		for {
			err := exec.CommandContext(probeCtx, "docker", "exec", provider, "/usr/local/bin/node", "-e", `fetch('http://127.0.0.1:8080/fixture').then(r=>process.exit(r.status===503?0:1)).catch(()=>process.exit(1))`).Run()
			if err == nil {
				break
			}
			if probeCtx.Err() != nil {
				t.Fatal("controlled HTTP dependency did not start")
			}
			time.Sleep(100 * time.Millisecond)
		}
		recipe := t.TempDir()
		if err := os.WriteFile(filepath.Join(recipe, "Dockerfile"), []byte("FROM "+base+"\nADD http://127.0.0.1:"+port+"/fixture /fixture\n"), 0600); err != nil {
			t.Fatal(err)
		}
		artifact := Artifact{BuildKey: strings.Repeat("c", 64), BuildInputDigest: strings.Repeat("d", 64), Platform: engine.Platform, Claimant: builder.OwnerScope, Generation: 1}
		var persisted *MaterializationAttempt
		sink := context.WithValue(ctx, materializationSinkKey{}, materializationSink(func(attempt *MaterializationAttempt) error {
			copyAttempt := *attempt
			if attempt.Candidate != nil {
				copyImage := *attempt.Candidate
				copyAttempt.Candidate = &copyImage
			}
			persisted = &copyAttempt
			return nil
		}))
		_, buildErr := builder.materializeLocal(sink, LocalMaterializationRecipe{Artifact: artifact, Directory: recipe, Arguments: []string{"--platform", artifact.Platform}, Inputs: []string{base}})
		var failure *ClassifiedError
		if !errors.As(buildErr, &failure) || failure.Class != FailureInfrastructure || persisted == nil || !persisted.Dispatched || !persisted.Finished || persisted.Candidate != nil {
			t.Fatalf("actual dependency failure was not a completed retryable Solve: attempt=%+v err=%v", persisted, buildErr)
		}
		artifact.Attempt = persisted
		failed := artifact
		failed.Status = ArtifactFailed
		if err := builder.cleanupUnpublishedAttempt(ctx, failed); err != nil {
			t.Fatalf("completed failure blocked explicit Retry: %v", err)
		}
		firstID := persisted.ID
		run("exec", provider, "/usr/local/bin/node", "-e", `require('fs').writeFileSync('/tmp/recovered','yes')`)
		artifact.Generation++
		attempt, err := prepareMaterializationAttempt(ctx, builder, artifact)
		if err != nil || attempt.ID == firstID {
			t.Fatalf("retry did not create a new fenced attempt: %+v %v", attempt, err)
		}
		artifact.Attempt = attempt
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_ = exec.CommandContext(cleanup, "docker", "image", "rm", attempt.Locator).Run()
		})
		rebuilt, err := builder.materializeLocal(sink, LocalMaterializationRecipe{Artifact: artifact, Directory: recipe, Arguments: []string{"--platform", artifact.Platform}, Inputs: []string{base}})
		if err != nil || rebuilt.Validate() != nil || persisted.Candidate == nil || *persisted.Candidate != rebuilt {
			t.Fatalf("recovered dependency did not rebuild: %+v %v", rebuilt, err)
		}
		if err := builder.InspectLocalImage(ctx, rebuilt); err != nil {
			t.Fatal(err)
		}
		calls, err := os.ReadFile(invocationLog)
		if err != nil || strings.Count(string(calls), "dispatch\n") != 4 {
			t.Fatalf("expected original, neighbor, failed and recovered builds: %q %v", calls, err)
		}
		t.Logf("local-dependency-retry: PASS; actual BuildKit HTTP 503 -> completed failure -> cleanup -> unchanged recipe HTTP 200 -> rebuilt exact Engine image=%s", rebuilt.ImageID)
	})
	t.Logf("local evidence: Engine=%s platform=%s image=%s recovered=%s neighbor=%s consumer=%s", local.EngineID, local.Platform, local.ImageID, recovered.ImageID, neighbor.ImageID, id)
}

// This bounded component proof exercises real materialization and verification;
// durable queue and packaged installation are proved by their existing suites.
func TestLocalMaterializationReusesDependenciesAndVerifiesCurrentRuntime(t *testing.T) {
	base := os.Getenv("PANDBOX_TEST_SANDBOX_IMAGE")
	if base == "" {
		t.Skip("owned Docker integration fixture required")
	}
	if !t.Run("canonical_npm_freeze", testCodexFreezeUsesCanonicalPackageMetadata) {
		return
	}
	if !t.Run("workspace_runtime_identity", func(t *testing.T) { testWorkspaceRuntimeIdentityOnDocker(t, base) }) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	t.Setenv("BUILDX_CONFIG", t.TempDir())
	labels := map[string]string{}
	if raw := os.Getenv("PANDBOX_RESOURCE_LABELS"); raw != "" {
		if err := json.Unmarshal([]byte(raw), &labels); err != nil {
			t.Fatal(err)
		}
	}
	owner := fmt.Sprintf("common-cache-slice-%d", time.Now().UnixNano())
	builder := BuildxBuilder{OwnerScope: owner, ImageLabels: labels}
	if err := builder.Preflight(ctx); err != nil {
		t.Fatal(err)
	}
	engine, err := builder.engineIdentity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Unique input forces a real cache miss without deleting any shared cache.
	input := []byte("pinned-small-input:" + owner)
	directory := t.TempDir()
	write := func(name string, data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(directory, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("dependency.lock", input)
	write("Dockerfile", []byte("FROM "+base+" AS dependencies\nUSER root\n"+
		"COPY dependency.lock /opt/pandbox/environment/cache-slice.lock\n"+
		"RUN cat /proc/sys/kernel/random/uuid > /opt/pandbox/environment/cache-slice-acquisition; chmod 0444 /opt/pandbox/environment/cache-slice-*\n"+
		"FROM dependencies\nCOPY --chmod=0444 current-runtime /opt/pandbox/runtime/cache-slice-version\n"+
		"COPY --chmod=0444 workspace-verify.mjs /opt/pandbox/runtime/workspace-verify.mjs\nUSER sandbox\n"))
	var acquisition, previousImage string
	for index, sample := range []struct {
		name, current string
		broken        bool
	}{
		{name: "cold", current: "current-runtime-v1"},
		{name: "warm_new_operation", current: "current-runtime-v1"},
		{name: "changed_current_runtime", current: "current-runtime-v2"},
		{name: "broken_current_verification", current: "current-runtime-v3", broken: true},
	} {
		if !t.Run(sample.name, func(t *testing.T) {
			if sample.name != "cold" && os.Getenv("PANDBOX_CI_EXTENDED") != "1" {
				t.Skip("extended repeats the generic recipe; canonical Codex warm/change/rejection proofs remain required")
			}
			started := time.Now()
			write("current-runtime", []byte(sample.current))
			verifier := workspaceVerify
			if sample.broken {
				verifier = []byte("throw new Error('deliberate current verification regression');\n")
			}
			write("workspace-verify.mjs", verifier)
			a := Artifact{BuildKey: sha256Hex([]byte(owner + sample.name)), BuildInputDigest: sha256Hex(input), Platform: engine.Platform, Claimant: owner, Generation: int64(index + 1)}
			locator := "pandbox-artifact:" + buildAttemptIdentity(a)
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				if output, err := exec.CommandContext(cleanup, "docker", "image", "rm", locator).CombinedOutput(); err != nil {
					t.Errorf("owned slice image cleanup: %v: %s", err, output)
				}
			})
			local, err := builder.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: directory, Arguments: []string{"--platform", engine.Platform}, Inputs: []string{base}})
			if err != nil {
				t.Fatal(err)
			}
			if local.ImageID == previousImage || local.EngineID != engine.EngineID || local.Platform != engine.Platform {
				t.Fatalf("new operation reused old materialization or changed Engine/platform: %+v", local)
			}
			previousImage = local.ImageID
			name := owner + "-" + sample.name
			args := appendDockerLabels([]string{"create", "--pull=never", "--name", name, "--memory", "64m", "--cpus", "0.25", "--pids-limit", "32", "--read-only", "--network", "none", "--user", "1000:1000", "--entrypoint", "/bin/sh"}, labels)
			args = append(args, local.ImageID, "-ceu", "id -u; cat /opt/pandbox/environment/cache-slice-acquisition; cat /opt/pandbox/runtime/cache-slice-version")
			// Register ownership cleanup before Create, including unknown replies.
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				if output, err := exec.CommandContext(cleanup, "docker", "rm", "-fv", name).CombinedOutput(); err != nil {
					t.Errorf("owned slice consumer cleanup: %v: %s", err, output)
				}
			})
			if output, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil {
				t.Fatalf("create real consumer: %v: %s", err, output)
			}
			output, err := exec.CommandContext(ctx, "docker", "start", "-a", name).CombinedOutput()
			if err != nil {
				t.Fatalf("read actual image: %v: %s", err, output)
			}
			parts := strings.Split(strings.TrimSpace(string(output)), "\n")
			if len(parts) != 3 || parts[0] != "1000" || len(parts[1]) != 36 || parts[2] != sample.current {
				t.Fatalf("UID, acquisition or current code mismatch: %q", output)
			}
			if acquisition == "" {
				acquisition = parts[1]
			} else if parts[1] != acquisition {
				t.Fatalf("unchanged dependency acquisition repeated: %s != %s", parts[1], acquisition)
			}
			proof, verifyErr := builder.verifyWorkspaceEnvironment(ctx, "docker", owner, a, local, t.TempDir())
			if sample.broken {
				if verifyErr == nil || proof != nil {
					t.Fatalf("warm cache accepted broken verifier: proof=%+v err=%v", proof, verifyErr)
				}
				var classified *ClassifiedError
				if !errors.As(verifyErr, &classified) || classified.Code != "workspace_probe_failed" || !strings.Contains(classified.Details, "deliberate current verification regression") {
					t.Fatalf("current verifier did not produce expected failure: %v", verifyErr)
				}
			} else if verifyErr != nil || proof == nil || proof.Image != local.ImageID {
				t.Fatalf("fresh ordinary workspace verification: proof=%+v err=%v", proof, verifyErr)
			}
			t.Logf("common-build-cache case=%s image=%s dependency_acquisition=%s fresh_verification_rejected=%t seconds=%.3f", sample.name, local.ImageID, acquisition, sample.broken, time.Since(started).Seconds())
		}) {
			return
		}
	}
	t.Run("canonical_codex_acquisition", func(t *testing.T) { testCanonicalCodexAcquisition(t, ctx, builder, base, engine.Platform) })
}

// This tiny distribution proves the canonical npm cache boundary, not Codex
// capabilities. The actual Default worker retains all five real probes.
func testCanonicalCodexAcquisition(t *testing.T, ctx context.Context, builder BuildxBuilder, base, platform string) {
	t.Helper()
	var archive bytes.Buffer
	compressed := gzip.NewWriter(&archive)
	tarball := tar.NewWriter(compressed)
	for name, contents := range map[string]string{
		"package/package.json": `{"name":"@openai/codex","version":"0.154.0","bin":{"codex":"codex.sh"},"scripts":{"install":"node install.cjs"}}`,
		"package/codex.sh":     "#!/bin/sh\nprintf 'codex-cli 0.154.0\\n'\n",
		"package/install.cjs":  `require('fs').writeFileSync('acquisition',require('crypto').randomUUID())`,
	} {
		if err := tarball.WriteHeader(&tar.Header{Name: name, Mode: 0755, Size: int64(len(contents))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tarball.Write([]byte(contents)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tarball.Close(); err != nil {
		t.Fatal(err)
	}
	if err := compressed.Close(); err != nil {
		t.Fatal(err)
	}
	sum := sha512.Sum512(archive.Bytes())
	integrity := "sha512-" + base64.StdEncoding.EncodeToString(sum[:])
	directory := t.TempDir()
	write := func(name, contents string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(directory, name), []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	sequence := 0
	build := func(inputs ...string) (artifact.LocalImage, string, error) {
		sequence++
		a := Artifact{BuildKey: sha256Hex([]byte(builder.OwnerScope + fmt.Sprint(sequence))), BuildInputDigest: sha256Hex(archive.Bytes()), Platform: platform, Claimant: builder.OwnerScope, Generation: int64(sequence)}
		locator := "pandbox-artifact:" + buildAttemptIdentity(a)
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_ = exec.CommandContext(cleanup, "docker", "image", "rm", locator).Run()
		})
		image, err := builder.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: directory, Arguments: []string{"--platform", platform}, Inputs: inputs})
		return image, locator, err
	}
	write("fixture.tgz", archive.String())
	write("Dockerfile", "FROM "+base+"\nUSER root\nENV npm_config_audit=false npm_config_fund=false\nCOPY fixture.tgz /pandbox-tiny-codex.tgz\n")
	_, prerequisite, err := build(base)
	if err != nil {
		t.Fatal(err)
	}
	lock := func(checksum string) string {
		value := map[string]any{"lockfileVersion": 3, "requires": true, "packages": map[string]any{
			"":                           map[string]any{"dependencies": map[string]string{"@openai/codex": "0.154.0"}},
			"node_modules/@openai/codex": map[string]any{"version": "0.154.0", "resolved": "file:/pandbox-tiny-codex.tgz", "integrity": checksum, "hasInstallScript": true, "bin": map[string]string{"codex": "codex.sh"}},
		}}
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	write("package.json", `{"private":true,"dependencies":{"@openai/codex":"0.154.0"}}`)
	write("package-lock.json", lock(integrity))
	write("Dockerfile", strings.ReplaceAll(codexDependencyDockerfile, "${PREREQUISITE_IMAGE}", prerequisite)+"FROM dependencies\nCOPY --chmod=0444 current-runtime /opt/pandbox/runtime/cache-slice-version\nCOPY --chmod=0444 workspace-verify.mjs /opt/pandbox/runtime/workspace-verify.mjs\nUSER sandbox\n")
	var firstAcquisition, previousImage string
	var dependencyLayers []string
	for _, sample := range []struct {
		name, current string
		broken        bool
	}{
		{"cold", "v1", false}, {"warm_new_operation", "v1", false}, {"current_runtime_changed", "v2", false}, {"current_verifier_broken", "v3", true},
	} {
		if !t.Run(sample.name, func(t *testing.T) {
			write("current-runtime", sample.current)
			verifier := string(workspaceVerify)
			if sample.broken {
				verifier = "throw new Error('deliberate Codex assembly verification regression');"
			}
			write("workspace-verify.mjs", verifier)
			local, _, err := build(prerequisite)
			if err != nil {
				t.Fatal(err)
			}
			image := local.ImageID
			if image == previousImage {
				t.Fatal("new operation reused the previous materialization identity")
			}
			previousImage = image
			layerOutput, err := exec.CommandContext(ctx, "docker", "image", "inspect", "--format", "{{json .RootFS.Layers}}", image).Output()
			var layers []string
			if err != nil || json.Unmarshal(layerOutput, &layers) != nil || len(layers) < 3 {
				t.Fatalf("inspect npm dependency layers: %s %v", layerOutput, err)
			}
			if dependencyLayers == nil {
				dependencyLayers = append([]string(nil), layers[:len(layers)-2]...)
			}
			if len(layers) != len(dependencyLayers)+2 {
				t.Fatal("current npm assembly changed dependency layer count")
			}
			for i, layer := range dependencyLayers {
				if layers[i] != layer {
					t.Fatal("current npm assembly replaced unchanged dependency layers")
				}
			}
			name := builder.OwnerScope + "-npm-" + fmt.Sprint(sequence)
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				_ = exec.CommandContext(cleanup, "docker", "rm", "-f", name).Run()
			})
			args := appendDockerLabels([]string{"run", "--rm", "--name", name, "--network", "none", "--memory", "64m", "--cpus", "0.25", "--pids-limit", "32", "--user", "1000:1000", "--entrypoint", "/bin/sh"}, builder.ImageLabels)
			args = append(args, image, "-ceu", "id -u; cat /bundle/codex/node_modules/@openai/codex/acquisition; echo; cat /opt/pandbox/runtime/cache-slice-version")
			output, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
			if err != nil {
				t.Fatalf("tiny npm public execution: %v %s", err, output)
			}
			parts := strings.Split(strings.TrimSpace(string(output)), "\n")
			if len(parts) != 3 || parts[0] != "1000" || len(parts[1]) != 36 || parts[2] != sample.current {
				t.Fatalf("unexpected current assembly: %q", output)
			}
			if firstAcquisition == "" {
				firstAcquisition = parts[1]
			} else if firstAcquisition != parts[1] {
				t.Fatal("canonical npm acquisition repeated")
			}
			a := Artifact{BuildKey: sha256Hex([]byte(name)), Platform: platform, Claimant: builder.OwnerScope, Generation: int64(sequence)}
			proof, verifyErr := builder.verifyWorkspaceEnvironment(ctx, "docker", builder.OwnerScope, a, local, t.TempDir())
			if sample.broken {
				var classified *ClassifiedError
				if verifyErr == nil || proof != nil || !errors.As(verifyErr, &classified) || classified.Code != "workspace_probe_failed" || !strings.Contains(classified.Details, "deliberate Codex assembly verification regression") {
					t.Fatalf("warm npm accepted broken current verifier: %v", verifyErr)
				}
			} else if verifyErr != nil || proof == nil || proof.Image != image {
				t.Fatalf("fresh npm assembly verification: %v", verifyErr)
			}
			t.Logf("canonical-codex-acquisition case=%s acquisition=%s current=%s image=%s rejected=%t", sample.name, firstAcquisition, sample.current, image, sample.broken)
		}) {
			return
		}
	}
	t.Run("bad_integrity", func(t *testing.T) {
		write("package-lock.json", lock("sha512-"+base64.StdEncoding.EncodeToString(make([]byte, 64))))
		_, _, err := build()
		var classified *ClassifiedError
		if err == nil || ctx.Err() != nil || !errors.As(err, &classified) || classified.Code != "build_recipe_failed" {
			t.Fatalf("invalid npm integrity was not rejected by the completed recipe: %v", err)
		}
	})
}
