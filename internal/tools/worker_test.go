package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/koltsovdev/pandbox/internal/environment"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const testGlabArchive = "pandbox-test-glab-archive"

type roundTripFunc func(*http.Request) (*http.Response, error)

func (function roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return function(request)
}

func testGlabSource(artifact *Artifact) *http.Client {
	artifact.Integrity = sha256Hex([]byte(testGlabArchive))
	return &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Status: "200 OK", Body: io.NopCloser(strings.NewReader(testGlabArchive)), Header: make(http.Header)}, nil
	})}
}

func TestDecodeCodexUsesOfficialLatestDistTagAndKeepsPrereleasesSearchable(t *testing.T) {
	document := `{"dist-tags":{"latest":"0.154.0"},"versions":{"0.154.0":{"dist":{"integrity":"sha512-stable","tarball":"https://registry.npmjs.org/stable.tgz"}},"0.155.0-alpha.1":{"dist":{"integrity":"sha512-alpha","tarball":"https://registry.npmjs.org/alpha.tgz"}}},"time":{"0.154.0":"2026-09-10T00:00:00Z","0.155.0-alpha.1":"2026-09-11T00:00:00Z"}}`
	releases, latest, err := decodeCodex(json.NewDecoder(strings.NewReader(document)))
	if err != nil {
		t.Fatal(err)
	}
	if latest != "0.154.0" || len(releases) != 2 {
		t.Fatalf("latest=%q releases=%+v", latest, releases)
	}
	if got := StableVersions(releases); len(got) != 1 || got[0] != "0.154.0" {
		t.Fatalf("stable versions = %v", got)
	}
}

func TestCodexProviderAcceptsRealisticPackumentLargerThanEightMiB(t *testing.T) {
	padding := strings.Repeat("x", 9<<20)
	document := fmt.Sprintf(`{"_padding":%q,"dist-tags":{"latest":"0.154.0"},"versions":{"0.154.0":{"dist":{"integrity":"sha512-stable","tarball":"https://registry.npmjs.org/stable.tgz"}}},"time":{}}`, padding)
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) { _, _ = response.Write([]byte(document)) }))
	defer server.Close()
	releases, latest, err := NewCodexProvider(server.URL).Discover(context.Background())
	if err != nil || latest != "0.154.0" || len(releases) != 1 {
		t.Fatalf("latest=%q releases=%d err=%v", latest, len(releases), err)
	}
}

func TestCodexProviderDistinguishesOversizeAndMalformedMetadata(t *testing.T) {
	provider := NewCodexProvider("unused").(*HTTPProvider)
	if _, err := readBoundedBody(bytes.NewReader(make([]byte, provider.maxBytes+1)), provider.maxBytes); !errors.Is(err, ErrMetadataTooLarge) {
		t.Fatalf("oversize error = %v", err)
	}
	if _, _, err := decodeCodex(json.NewDecoder(strings.NewReader(`{"dist-tags":`))); err == nil || errors.Is(err, ErrMetadataTooLarge) {
		t.Fatalf("malformed error = %v", err)
	}
}

func TestDecodeCodexExcludesNativePackagesButKeepsCLIPrereleases(t *testing.T) {
	document := `{"dist-tags":{"latest":"0.154.0"},"versions":{"0.154.0":{"dist":{"integrity":"a","tarball":"stable"}},"0.155.0-alpha.1":{"dist":{"integrity":"b","tarball":"alpha"}},"0.154.0-linux-x64":{"dist":{"integrity":"c","tarball":"linux"}},"0.154.0-darwin-arm64":{"dist":{"integrity":"d","tarball":"darwin"}},"0.154.0-win32-x64":{"dist":{"integrity":"e","tarball":"windows"}}},"time":{}}`
	releases, _, err := decodeCodex(json.NewDecoder(strings.NewReader(document)))
	if err != nil {
		t.Fatal(err)
	}
	if len(releases) != 2 || !containsRelease(releases, "0.155.0-alpha.1") {
		t.Fatalf("filtered releases = %+v", releases)
	}
}

func TestGitLabCatalogFollowsEveryReleasePage(t *testing.T) {
	pageRequests := 0
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/releases":
			pageRequests++
			page := request.URL.Query().Get("page")
			version := "1.2.0"
			if page == "1" {
				response.Header().Set("X-Next-Page", "2")
				version = "1.3.0"
			}
			_, _ = fmt.Fprintf(response, `[{"tag_name":"v%s","released_at":"2026-01-01T00:00:00Z","assets":{"links":[{"name":"checksums.txt","direct_asset_url":"/checksums"}]}}]`, version)
		case "/checksums":
			_, _ = fmt.Fprintln(response, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa  glab_1.3.0_linux_amd64.tar.gz")
			_, _ = fmt.Fprintln(response, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb  glab_1.2.0_linux_amd64.tar.gz")
		default:
			http.NotFound(response, request)
		}
	}))
	defer server.Close()

	provider := NewGitLabCLIProviderForPlatform(server.URL+"/releases?per_page=1", "linux/amd64")
	releases, latest, err := provider.Discover(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if pageRequests != 2 || len(releases) != 2 || latest != "1.3.0" {
		t.Fatalf("requests=%d releases=%+v latest=%q", pageRequests, releases, latest)
	}
}

func TestGitLabCatalogDoesNotReplaceLatestWhenItsChecksumIsUnavailable(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/releases":
			_, _ = fmt.Fprint(response, `[{"tag_name":"v1.117.0","released_at":"2026-09-10T00:00:00Z","assets":{"links":[{"name":"checksums.txt","url":"/new-checksum"}]}},{"tag_name":"v1.116.0","released_at":"2026-09-09T00:00:00Z","assets":{"links":[{"name":"checksums.txt","url":"/old-checksum"}]}}]`)
		case "/new-checksum":
			http.Error(response, "temporary unavailable", http.StatusServiceUnavailable)
		case "/old-checksum":
			_, _ = fmt.Fprintln(response, strings.Repeat("a", 64)+"  glab_1.116.0_linux_amd64.tar.gz")
		default:
			http.NotFound(response, request)
		}
	}))
	defer server.Close()
	if releases, latest, err := NewGitLabCLIProviderForPlatform(server.URL+"/releases", "linux/amd64").Discover(context.Background()); err == nil {
		t.Fatalf("incomplete latest was published: latest=%q releases=%+v", latest, releases)
	}
}

func TestWorkerLeaseAlwaysOutlivesBuildDeadline(t *testing.T) {
	worker, err := NewWorker(workerRepositoryStub{}, []ReleaseProvider{providerStub{}}, builderStub{}, WorkerConfig{Lease: time.Second, BuildTimeout: time.Minute, Service: ServiceConfig{BaseImage: "sha256:base"}})
	if err != nil {
		t.Fatal(err)
	}
	if worker.config.Lease <= worker.config.BuildTimeout {
		t.Fatalf("lease %s does not fence build timeout %s", worker.config.Lease, worker.config.BuildTimeout)
	}
}

func TestWorkerBuildLoopDoesNotWaitForBlockedDiscovery(t *testing.T) {
	for _, withReleaseWarm := range []bool{true, false} {
		t.Run(fmt.Sprintf("release_warm_%t", withReleaseWarm), func(t *testing.T) {
			provider := &blockingProvider{entered: make(chan struct{}), release: make(chan struct{})}
			repository := &queueRepository{claimed: make(chan struct{})}
			providers := []ReleaseProvider{provider}
			if !withReleaseWarm {
				providers = nil
			}
			worker, err := NewWorker(repository, providers, builderStub{}, WorkerConfig{Mise: blockingRegistry{provider}, PollEvery: time.Millisecond, RefreshEvery: time.Hour, DiscoveryTimeout: time.Second, Service: ServiceConfig{BaseImage: "base"}})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() { defer close(done); _ = worker.Run(ctx) }()
			select {
			case <-provider.entered:
			case <-time.After(time.Second):
				t.Fatal("metadata registry did not start")
			}
			select {
			case <-repository.claimed:
			case <-time.After(time.Second):
				t.Fatal("artifact queue blocked behind discovery")
			}
			close(provider.release)
			cancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("worker did not stop")
			}
		})
	}
	if _, err := NewWorker(workerRepositoryStub{}, nil, builderStub{}, WorkerConfig{}); err == nil {
		t.Fatal("worker without a release metadata source accepted")
	}
}

func TestWorkerRetriesCleanupAfterArtifactBuildIsPermanentlyFailed(t *testing.T) {
	artifact := Artifact{BuildKey: strings.Repeat("a", 64), Generation: 3, Status: ArtifactFailed, CleanupPending: true}
	repository := &cleanupRepository{artifact: artifact}
	cleaner := &cleanupBuilder{failures: 1}
	worker, err := NewWorker(repository, []ReleaseProvider{providerStub{}}, cleaner, WorkerConfig{Service: ServiceConfig{BaseImage: "sha256:base"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.BuildOne(context.Background()); err == nil {
		t.Fatal("first cleanup unexpectedly succeeded while the runtime was unavailable")
	}
	if repository.completed || !repository.deferred || repository.deferredDelay != time.Second || repository.deferredReason == "" || cleaner.calls != 1 {
		t.Fatalf("cleanup after first pass: completed=%t deferred=%t delay=%s reason=%q calls=%d", repository.completed, repository.deferred, repository.deferredDelay, repository.deferredReason, cleaner.calls)
	}
	if err := worker.BuildOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !repository.completed || cleaner.calls != 2 {
		t.Fatalf("cleanup after recovery: completed=%t calls=%d", repository.completed, cleaner.calls)
	}
	if repository.artifact.Status != ArtifactFailed {
		t.Fatalf("cleanup changed permanent build result to %q", repository.artifact.Status)
	}
}

func TestWorkerReprobesReadyArtifactWithoutRebuildingImage(t *testing.T) {
	artifact := Artifact{BuildKey: strings.Repeat("a", 64), Tool: "codex", Version: "0.157.0", Platform: "linux/amd64", BaseImage: "base", RecipeRevision: CurrentRecipeRevision, SourceIdentity: "npm:0.157.0", Integrity: "sha512-x", BuildInputDigest: "lock", Image: "sha256:" + strings.Repeat("b", 64), Status: ArtifactReady, CapabilityRetryClaimant: "worker", CapabilityRetryGeneration: 4}
	evidence := testArtifactEvidence(artifact)
	evidence.LocalImage = localTestImage("sha256:" + strings.Repeat("b", 64))
	encoded, _ := json.Marshal(evidence)
	repository := &capabilityRetryRepository{artifact: artifact}
	builder := &capabilityRetryBuilder{evidence: string(encoded)}
	worker, err := NewWorker(repository, []ReleaseProvider{providerStub{}}, builder, WorkerConfig{Service: ServiceConfig{BaseImage: "sha256:base"}})
	if err != nil {
		t.Fatal(err)
	}
	worker.id = "worker"
	if err := worker.BuildOne(t.Context()); err != nil {
		t.Fatal(err)
	}
	if builder.buildCalls != 0 || builder.reprobeCalls != 1 || !repository.completed || repository.completedEvidence != string(encoded) {
		t.Fatalf("build=%d reprobe=%d completed=%t", builder.buildCalls, builder.reprobeCalls, repository.completed)
	}
}

func TestArtifactCleanupBackoffIsBounded(t *testing.T) {
	tests := []struct {
		name     string
		attempts int64
		want     time.Duration
	}{
		{name: "first", attempts: 0, want: time.Second},
		{name: "second", attempts: 1, want: 2 * time.Second},
		{name: "fifth", attempts: 4, want: 16 * time.Second},
		{name: "bounded", attempts: 20, want: 30 * time.Second},
		{name: "invalid count", attempts: -1, want: time.Second},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := artifactCleanupBackoff(test.attempts); got != test.want {
				t.Fatalf("artifactCleanupBackoff(%d) = %s, want %s", test.attempts, got, test.want)
			}
		})
	}
}

func TestBuildxBuilderUsesFrozenInputsAndAttemptDigest(t *testing.T) {
	directory := t.TempDir()
	binary := filepath.Join(directory, "docker")
	trace := filepath.Join(directory, "trace")
	digest := "sha256:" + strings.Repeat("d", 64)
	script := `#!/bin/sh
printf '%s\n' "$*" >> "$PANDBOX_TEST_TRACE"
if [ "$1 $2" = "buildx build" ]; then
  while [ "$#" -gt 0 ]; do
    if [ "$1" = "--metadata-file" ]; then shift; printf '{"containerimage.digest":"%s"}\n' "$PANDBOX_TEST_DIGEST" > "$1"; break; fi
    shift
  done
fi
if [ "$1" = "run" ]; then
  while [ "$#" -gt 0 ]; do
    if [ "$1" = "--cidfile" ]; then shift; printf '%s\n' 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee' > "$1"; break; fi
    shift
  done
fi
if [ "$1 $2" = "container inspect" ]; then
  printf '{"io.pandbox.tool-smoke":"true","io.pandbox.tool-owner":"installation","io.pandbox.tool-build-key":"%s","io.pandbox.tool-attempt":"%s","io.pandbox.tool-claimant":"","io.pandbox.tool-generation":"0"}\n' "$PANDBOX_TEST_BUILD_KEY" "$PANDBOX_TEST_ATTEMPT"
fi
exit 0
`
	if err := os.WriteFile(binary, []byte(localDockerFixtureScript(script)), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PANDBOX_TEST_TRACE", trace)
	t.Setenv("PANDBOX_TEST_DIGEST", digest)
	artifact := Artifact{BuildKey: strings.Repeat("b", 64), Tool: "gitlab-cli", Version: "1.116.0", SourceIdentity: "release", SourceURL: "https://example.invalid/glab.tar.gz", Integrity: strings.Repeat("a", 64), Platform: "linux/amd64", BaseImage: "base@sha256:" + strings.Repeat("c", 64), RecipeRevision: CurrentRecipeRevision}
	sourceClient := testGlabSource(&artifact)
	t.Setenv("PANDBOX_TEST_BUILD_KEY", artifact.BuildKey)
	t.Setenv("PANDBOX_TEST_ATTEMPT", buildAttemptIdentity(artifact))
	image, evidence, err := (BuildxBuilder{DockerBinary: binary, SourceClient: sourceClient, OwnerScope: "installation", ImageLabels: map[string]string{"z.owner": "worker", "a.scope": "test"}}).Build(context.Background(), artifact)
	if err != nil {
		t.Fatal(err)
	}
	traceBytes, err := os.ReadFile(trace)
	if err != nil {
		t.Fatal(err)
	}
	commands := string(traceBytes)
	aliasIdentity := sha256Hex([]byte(fmt.Sprintf("%s\x00%s\x00%d", artifact.BuildKey, artifact.Claimant, artifact.Generation)))
	baseAlias := "pandbox-build-base:" + aliasIdentity[:32]
	for _, expected := range []string{"image tag " + artifact.BaseImage + " " + baseAlias, "--build-arg BASE_IMAGE=" + baseAlias, "--build-arg FROZEN_BASE_IMAGE=" + artifact.BaseImage, "--build-arg PANDBOX_BUILD_KEY=" + artifact.BuildKey, "--build-arg PANDBOX_RECIPE_REVISION=" + artifact.RecipeRevision, "--build-arg SOURCE_INTEGRITY=" + artifact.Integrity, "--label a.scope=test --label z.owner=worker", "--metadata-file", "--load", "run --name pandbox-tool-smoke-"} {
		if !strings.Contains(commands, expected) {
			t.Fatalf("commands missing %q:\n%s", expected, commands)
		}
	}
	if !strings.Contains(commands, "--cpus 1 --cpu-shares") {
		t.Fatalf("one-CPU Engine was not used for smoke: %s", commands)
	}
	if image != digest {
		t.Fatalf("image = %q", image)
	}
	if err := validateBuildResult(artifact, image, evidence); err != nil {
		t.Fatal(err)
	}
}

func TestBuildxBuilderRejectsUnknownRecipeBeforeDocker(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "docker")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\nexit 99\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	artifact := Artifact{RecipeRevision: "unknown-recipe"}
	if _, _, err := (BuildxBuilder{DockerBinary: binary}).Build(context.Background(), artifact); err == nil || !strings.Contains(err.Error(), "unsupported frozen tool recipe") {
		t.Fatalf("unknown recipe error = %v", err)
	}
}

func TestBuildxBuilderReprobesExactImmutableImageWithoutBuild(t *testing.T) {
	directory := t.TempDir()
	trace := filepath.Join(directory, "trace")
	docker := filepath.Join(directory, "docker")
	script := `#!/bin/sh
printf '%s\n' "$*" >> "$PANDBOX_TEST_TRACE"
if [ "$1" = pull ]; then exit 0; fi
if [ "$1 $2" = "ps -aq" ]; then exit 0; fi
if [ "$1" = create ]; then
  shift
  while [ "$#" -gt 0 ]; do
    if [ "$1" = --cidfile ]; then shift; printf '%064d' 0 > "$1"; fi
    shift
  done
  printf '%064d\n' 0
  exit 0
fi
if [ "$1" = cp ]; then
  cat >/dev/null
  exit 0
fi
if [ "$1" = start ]; then
  printf 'PANDBOX_PLAIN_TUI_CAPABILITY={'
  exit 0
fi
if [ "$1" = logs ]; then
  if [ "$PANDBOX_TEST_LOGS_FAIL" = 1 ]; then exit 73; fi
  if [ "$PANDBOX_TEST_LOGS_TRUNCATE" = 1 ]; then printf 'PANDBOX_PLAIN_TUI_CAPABILITY={'; exit 0; fi
  printf '%s\n' \
    'PANDBOX_MANAGED_EXEC_CAPABILITY={"status":"verified"}' \
    'PANDBOX_PLAIN_TUI_CAPABILITY={"status":"verified"}' \
    'PANDBOX_APP_SERVER_CAPABILITY={"status":"verified"}' \
    'PANDBOX_AUTH_OWNER_CAPABILITY={"status":"unsupported","reason_code":"owner_refresh_contract_mismatch"}' \
    'PANDBOX_OBSERVER_CAPABILITY={"status":"verified","adapter_contract":"codex-app-server-v1","metadata_provider":"proxy-v1"}'
  exit 0
fi
if [ "$1 $2" = "container inspect" ]; then
  printf '{"io.pandbox.tool-smoke":"true","io.pandbox.tool-owner":"test","io.pandbox.tool-build-key":"%s","io.pandbox.tool-attempt":"%s","io.pandbox.tool-claimant":"worker","io.pandbox.tool-generation":"2"}\n' "$PANDBOX_TEST_BUILD_KEY" "$PANDBOX_TEST_ATTEMPT"
  exit 0
fi
if [ "$1" = rm ]; then exit 0; fi
exit 91
`
	if err := os.WriteFile(docker, []byte(localDockerFixtureScript(script)), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PANDBOX_TEST_TRACE", trace)
	t.Setenv("PANDBOX_TEST_LOGS_FAIL", "0")
	t.Setenv("PANDBOX_TEST_LOGS_TRUNCATE", "0")
	artifact := Artifact{BuildKey: strings.Repeat("a", 64), Tool: "codex", Version: "0.157.0", Platform: "linux/amd64", BaseImage: "base", RecipeRevision: CurrentRecipeRevision, SourceIdentity: "npm:0.157.0", Integrity: "sha512-x", BuildInputDigest: "lock", Image: "sha256:" + strings.Repeat("b", 64), Status: ArtifactReady, CapabilityRetryClaimant: "worker", CapabilityRetryGeneration: 2}
	probeArtifact := artifact
	probeArtifact.Claimant, probeArtifact.Generation = artifact.CapabilityRetryClaimant, artifact.CapabilityRetryGeneration
	t.Setenv("PANDBOX_TEST_BUILD_KEY", artifact.BuildKey)
	t.Setenv("PANDBOX_TEST_ATTEMPT", buildAttemptIdentity(probeArtifact))
	evidence := testArtifactEvidence(artifact)
	evidence.ProbeProfile = CodexProbeProfileV3
	evidence.Codex.PlainTUI = CapabilityResult{Status: CapabilityProbeError, ReasonCode: "deadline_exceeded"}
	evidence.LocalImage = localTestImage("sha256:" + strings.Repeat("b", 64))
	encoded, _ := json.Marshal(evidence)
	artifact.Evidence = string(encoded)
	artifact.LocalImage = proofLocalTest(artifact.Evidence)
	updated, err := (BuildxBuilder{DockerBinary: docker, OwnerScope: "test", ImageLabels: map[string]string{"z.owner": "worker", "a.scope": "test"}}).ReprobeCapabilities(t.Context(), artifact)
	if err != nil {
		t.Fatal(err)
	}
	proof, err := ParseArtifactEvidence(updated)
	if err != nil || proof.Image != artifact.Image || proof.ProbeProfile != CodexProbeProfileV3 || proof.Codex.PlainTUI.Status != CapabilityVerified || proof.Codex.AuthOwner.Status != CapabilityVerified {
		t.Fatalf("reprobe proof = %+v err=%v", proof, err)
	}
	for _, failure := range []string{"PANDBOX_TEST_LOGS_FAIL", "PANDBOX_TEST_LOGS_TRUNCATE"} {
		t.Run(failure, func(t *testing.T) {
			t.Setenv(failure, "1")
			if accepted, err := (BuildxBuilder{DockerBinary: docker, OwnerScope: "test"}).ReprobeCapabilities(t.Context(), artifact); err == nil || accepted != "" {
				t.Fatalf("unconfirmed evidence accepted: %q, %v", accepted, err)
			}
		})
	}
	commands, err := os.ReadFile(trace)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(commands), "logs --tail 20 "+strings.Repeat("0", 64)) {
		t.Fatalf("completed evidence was not read by immutable container ID: %s", commands)
	}
	if !strings.Contains(string(commands), "--cpus 1 --cpu-shares") {
		t.Fatalf("one-CPU Engine was not used for the capability reprobe: %s", commands)
	}
	if strings.Contains(string(commands), "buildx build") || !strings.Contains(string(commands), "image inspect --format {{json .}} "+artifact.Image) || !strings.Contains(string(commands), "create --name pandbox-tool-capability-") || !strings.Contains(string(commands), "--label a.scope=test --label z.owner=worker --platform linux/amd64") || !strings.Contains(string(commands), "cp - pandbox-tool-capability-") || !strings.Contains(string(commands), "start --attach pandbox-tool-capability-") || strings.Contains(string(commands), "--mount") || !strings.Contains(string(commands), "--mode tui") || strings.Contains(string(commands), "--mode exec") || strings.Contains(string(commands), "codex_auth_owner_probe.mjs") {
		t.Fatalf("unexpected reprobe commands:\n%s", commands)
	}
	t.Run("workspace daemon socket", func(t *testing.T) {
		artifact.Kind, artifact.Environment = ArtifactWorkspaceEnvironment, &environment.Resolution{}
		evidence.Kind = artifact.Kind
		encoded, _ := json.Marshal(evidence)
		artifact.Evidence = string(encoded)
		if err := os.Truncate(trace, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := (BuildxBuilder{DockerBinary: docker, OwnerScope: "test"}).ReprobeCapabilities(t.Context(), artifact); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(trace)
		if err != nil {
			t.Fatal(err)
		}
		before, command, found := strings.Cut(string(raw), "run_probe plain_tui --marker PANDBOX_PLAIN_TUI_CAPABILITY= env ")
		if !found || !strings.Contains(before, ". /opt/pandbox/runtime/process-profile.sh\n") {
			t.Fatal("the workspace reprobe did not source its process profile before plain TUI")
		}
		tmpdir := "/workspace/.pandbox-tmp"
		if value, ok := strings.CutPrefix(strings.Fields(command)[0], "TMPDIR="); ok {
			tmpdir = value
		}
		socket := filepath.Join(tmpdir, "pandbox-codex-auth-probe-XXXXXX", "codex-state", "app-server-control", "app-server-control.sock")
		if len(socket) >= 108 {
			t.Fatalf("plain TUI probe socket is %d bytes and must fit in sockaddr_un: %s", len(socket), socket)
		}
	})
}

func TestWorkerAlternatesCapabilityRetriesWithQueuedBuilds(t *testing.T) {
	retryArtifact := Artifact{BuildKey: strings.Repeat("a", 64), Tool: "codex", Version: "0.157.0", Platform: "linux/amd64", BaseImage: "base", RecipeRevision: CurrentRecipeRevision, SourceIdentity: "npm:0.157.0", Integrity: "sha512-retry", BuildInputDigest: "retry-lock", Image: "sha256:" + strings.Repeat("b", 64), Status: ArtifactReady, CapabilityRetryClaimant: "worker", CapabilityRetryGeneration: 4}
	retryEvidence := testArtifactEvidence(retryArtifact)
	retryEvidence.LocalImage = localTestImage("sha256:" + strings.Repeat("b", 64))
	retryBytes, _ := json.Marshal(retryEvidence)

	buildArtifact := Artifact{BuildKey: strings.Repeat("d", 64), Tool: "gitlab-cli", Version: "1.0.0", Platform: "linux/amd64", BaseImage: "base", RecipeRevision: CurrentRecipeRevision, SourceIdentity: "release:1.0.0", Integrity: strings.Repeat("e", 64), Status: ArtifactBuilding, Claimant: "worker", Generation: 1}
	buildEvidence := ArtifactEvidence{SchemaVersion: CapabilityEvidenceVersion, LocalImage: localTestImage("sha256:" + strings.Repeat("1", 64)), Image: "sha256:" + strings.Repeat("1", 64), BuildKey: buildArtifact.BuildKey, Platform: buildArtifact.Platform, BaseImage: buildArtifact.BaseImage, RecipeRevision: buildArtifact.RecipeRevision, SourceIdentity: buildArtifact.SourceIdentity, SourceIntegrity: buildArtifact.Integrity, Tool: buildArtifact.Tool, Version: buildArtifact.Version}
	buildBytes, _ := json.Marshal(buildEvidence)

	repository := &fairCapabilityRetryRepository{retryArtifact: retryArtifact, buildArtifact: buildArtifact}
	builder := &fairCapabilityRetryBuilder{retryEvidence: string(retryBytes), buildImage: buildEvidence.Image, buildEvidence: string(buildBytes)}
	worker, err := NewWorker(repository, []ReleaseProvider{providerStub{}}, builder, WorkerConfig{Service: ServiceConfig{BaseImage: "base"}})
	if err != nil {
		t.Fatal(err)
	}
	worker.id = "worker"
	if err := worker.BuildOne(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := worker.BuildOne(t.Context()); err != nil {
		t.Fatal(err)
	}
	if builder.reprobeCalls != 1 || builder.buildCalls != 1 || repository.completedBuilds != 1 {
		t.Fatalf("reprobes=%d builds=%d completed=%d", builder.reprobeCalls, builder.buildCalls, repository.completedBuilds)
	}
}

func TestCodexBuildContextGatesTheFrozenArtifactWithBehavioralAuthProbe(t *testing.T) {
	artifact := Artifact{Tool: "codex", Version: "0.154.0", SourceURL: "https://registry.npmjs.org/@openai/codex/-/codex-0.154.0.tgz", Integrity: "sha512-fixture", RecipeRevision: CurrentRecipeRevision}
	artifact.BuildInput = []byte(fmt.Sprintf(`{"packages":{"node_modules/@openai/codex":{"version":%q,"integrity":%q,"resolved":%q}}}`, artifact.Version, artifact.Integrity, artifact.SourceURL))
	artifact.BuildInputDigest = sha256Hex(artifact.BuildInput)
	directory := t.TempDir()
	if err := materializeBuildContext(context.Background(), directory, artifact); err != nil {
		t.Fatal(err)
	}
	probe, err := os.ReadFile(filepath.Join(directory, "codex_auth_consumer_probe.mjs"))
	if err != nil || !bytes.Equal(probe, codexAuthConsumerProbe) {
		t.Fatalf("embedded consumer probe differs: err=%v", err)
	}
	for _, required := range []string{"projection-ok", "consumerRefreshes", "chatgpt_user_id", "read_only_boundary_unproven", "projection_preserved", "uid: 1000", "--mode"} {
		if !bytes.Contains(probe, []byte(required)) {
			t.Fatalf("behavioral probe does not enforce consumer boundary %q", required)
		}
	}
	dockerfile, err := os.ReadFile(filepath.Join(directory, "Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	for _, required := range []string{"COPY --chown=1000:1000 probe-failure-loader.mjs failure-diagnostics.mjs codex_auth_consumer_probe.mjs codex_auth_probe_result.mjs codex_auth_tui_probe.mjs codex_auth_appserver_probe.mjs codex_auth_owner_probe.mjs codex_capability_probe_runner.mjs ./", "run_probe managed_exec --file /bundle/.pandbox-managed-exec-capability.json", "run_probe plain_tui --file /bundle/.pandbox-plain-tui-capability.json", "run_probe app_server --file /bundle/.pandbox-app-server-capability.json", "run_probe auth_owner --file /bundle/.pandbox-auth-owner-capability.json", "run_probe observer --file /bundle/.pandbox-observer-capability.json", "--mode exec", "--mode tui", "--mode app-server", "node codex_auth_owner_probe.mjs", "/opt/pandbox/runtime/codex-artifact-observer-probe.mjs"} {
		if !strings.Contains(string(dockerfile), required) {
			t.Fatalf("frozen artifact does not enforce %q:\n%s", required, dockerfile)
		}
	}
}

func TestDecodeCodexObserverCapabilityIgnoresVersionDiagnostics(t *testing.T) {
	output := []byte("WARNING: proceeding, even though PATH aliases are unavailable\n" + codexObserverCapabilityMarker + `{"status":"verified","adapter_contract":"codex-app-server-v1","metadata_provider":"proxy-v1"}` + "\n")
	result, err := decodeCodexObserverCapability(output)
	if err != nil {
		t.Fatal(err)
	}
	if result.Status != CapabilityVerified || result.AdapterContract != CodexObserverContractV1 || result.MetadataProvider != CodexObserverProviderV1 {
		t.Fatalf("observer capability = %+v", result)
	}
	for _, malformed := range [][]byte{
		[]byte(`{"status":"verified"}`),
		[]byte(codexObserverCapabilityMarker + `{"status":"unverified"}`),
		[]byte(codexObserverCapabilityMarker + `{`),
	} {
		if _, err := decodeCodexObserverCapability(malformed); err == nil {
			t.Fatalf("malformed observer capability was accepted: %q", malformed)
		}
	}
}

func TestValidateBuildResultKeepsRoleCapabilitiesIndependent(t *testing.T) {
	artifact := Artifact{BuildKey: strings.Repeat("b", 64), Tool: "codex", Version: "9.99.0", Platform: "linux/amd64", BaseImage: "base", RecipeRevision: CurrentRecipeRevision, SourceIdentity: "npm:9.99.0", Integrity: "sha512-x", BuildInputDigest: "lock"}
	image := "sha256:" + strings.Repeat("a", 64)
	artifact.Image = image
	evidence := testArtifactEvidence(artifact)
	evidence.LocalImage = localTestImage("sha256:" + strings.Repeat("a", 64))
	evidence.Codex.AuthOwner = CapabilityResult{Status: CapabilityUnsupported, ReasonCode: "owner_contract_mismatch"}
	evidence.Codex.Observer = CapabilityResult{Status: CapabilityProbeError, ReasonCode: "observer_probe_unavailable"}
	encoded, _ := json.Marshal(evidence)
	if err := validateBuildResult(artifact, image, string(encoded)); err != nil {
		t.Fatalf("consumer-capable artifact was rejected because optional roles failed: %v", err)
	}
	artifact.Evidence = string(encoded)
	artifact.LocalImage = proofLocalTest(artifact.Evidence)
	if !artifactSupportsRole(artifact, "plain-tui") || artifactSupportsRole(artifact, "auth-owner") || artifactSupportsRole(artifact, "observer") {
		t.Fatalf("role readiness did not preserve independent evidence: %+v", evidence.Codex)
	}

	evidence.Codex.PlainTUI = CapabilityResult{Status: CapabilityUnsupported, ReasonCode: "tui_contract_mismatch"}
	evidence.Codex.AuthOwner = CapabilityResult{Status: CapabilityVerified}
	encoded, _ = json.Marshal(evidence)
	artifact.Evidence = string(encoded)
	artifact.LocalImage = proofLocalTest(artifact.Evidence)
	if artifactSupportsRole(artifact, "plain-tui") || !artifactSupportsRole(artifact, "auth-owner") {
		t.Fatalf("owner evidence incorrectly made TUI available: %+v", evidence.Codex)
	}
}

func TestCapabilityProbeFailureIsInfrastructureNotCompatibility(t *testing.T) {
	for _, output := range [][]byte{
		[]byte(`{"status":"probe_error","mode":"tui"}`),
		[]byte(`{"status":"probe_error","reason_code":"observer_probe_unavailable"}`),
	} {
		if !capabilityProbeUnavailable(output) {
			t.Fatalf("probe error was not recognized: %s", output)
		}
	}
	for _, output := range [][]byte{
		[]byte(`{"status":"unsupported","mode":"tui"}`),
		[]byte(`{"status":"unsupported","reason_code":"observer_contract_mismatch"}`),
	} {
		if capabilityProbeUnavailable(output) {
			t.Fatalf("contract result was misclassified as infrastructure: %s", output)
		}
	}
	if !requiredCapabilityUnsupported([]byte(codexManagedExecCapabilityMarker + `{"status":"unsupported","reason_code":"contract_mismatch"}`)) {
		t.Fatal("required compatibility failure was not recognized")
	}
	if requiredCapabilityUnsupported([]byte(`{"status":"unsupported","reason_code":"observer_contract_mismatch"}`)) {
		t.Fatal("optional observer limitation was treated as a required incompatibility")
	}
}

func TestBuildxBuilderClassifiesGlabHTTP503BeforeBuildx(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		response.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	directory := t.TempDir()
	trace := filepath.Join(directory, "trace")
	binary := filepath.Join(directory, "docker")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$PANDBOX_TEST_TRACE\"\nexit 0\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PANDBOX_TEST_TRACE", trace)
	artifact := Artifact{BuildKey: strings.Repeat("b", 64), Tool: "gitlab-cli", Version: "1.116.0", SourceIdentity: "release", SourceURL: server.URL + "/glab.tar.gz", Integrity: sha256Hex([]byte("unused")), Platform: "linux/amd64", BaseImage: "sha256:" + strings.Repeat("c", 64), RecipeRevision: CurrentRecipeRevision}
	_, _, err := (BuildxBuilder{DockerBinary: binary, SourceClient: server.Client(), OwnerScope: "installation"}).Build(context.Background(), artifact)
	var classified *ClassifiedError
	if !errors.As(err, &classified) || classified.Class != FailureInfrastructure || classified.Code != "source_unavailable" || classified.Stage != "source_download" {
		t.Fatalf("HTTP 503 classification = %#v (%v), want infrastructure/source_unavailable/source_download", classified, err)
	}
	commands, readErr := os.ReadFile(trace)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if strings.Contains(string(commands), "buildx build") {
		t.Fatalf("Buildx ran after typed source failure:\n%s", commands)
	}
}

func TestBuildxBuilderRetriesInterruptedGlabBodyBeforeBuildx(t *testing.T) {
	for _, test := range []struct {
		name    string
		handler http.HandlerFunc
		timeout time.Duration
	}{
		{
			name: "truncated response",
			handler: func(response http.ResponseWriter, _ *http.Request) {
				response.Header().Set("Content-Length", "16")
				_, _ = response.Write([]byte("part"))
			},
		},
		{
			name: "body read timeout",
			handler: func(response http.ResponseWriter, _ *http.Request) {
				response.Header().Set("Content-Length", "16")
				_, _ = response.Write([]byte("part"))
				response.(http.Flusher).Flush()
				time.Sleep(2 * time.Second)
			},
			timeout: 500 * time.Millisecond,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewTLSServer(test.handler)
			defer server.Close()
			client := server.Client()
			client.Timeout = test.timeout
			directory := t.TempDir()
			trace := filepath.Join(directory, "trace")
			binary := filepath.Join(directory, "docker")
			if err := os.WriteFile(binary, []byte("#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$PANDBOX_TEST_TRACE\"\nexit 0\n"), 0o700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PANDBOX_TEST_TRACE", trace)
			artifact := Artifact{BuildKey: strings.Repeat("b", 64), Tool: "gitlab-cli", Version: "1.116.0", SourceIdentity: "release", SourceURL: server.URL + "/glab.tar.gz", Integrity: sha256Hex([]byte("complete archive")), Platform: "linux/amd64", BaseImage: "sha256:" + strings.Repeat("c", 64), RecipeRevision: CurrentRecipeRevision}
			_, _, err := (BuildxBuilder{DockerBinary: binary, SourceClient: client, OwnerScope: "installation"}).Build(context.Background(), artifact)
			var classified *ClassifiedError
			if !errors.As(err, &classified) || classified.Class != FailureInfrastructure || classified.Code != "source_download_interrupted" || classified.Stage != "source_download" {
				t.Fatalf("body interruption classification = %#v (%v), want infrastructure/source_download_interrupted/source_download", classified, err)
			}
			commands, readErr := os.ReadFile(trace)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if strings.Contains(string(commands), "buildx build") {
				t.Fatalf("Buildx ran with a partial source archive:\n%s", commands)
			}
		})
	}
}

func TestGlabSourceLocalStorageFailureIsNotIntegrityFailure(t *testing.T) {
	artifact := Artifact{SourceURL: "https://example.invalid/glab.tar.gz", Integrity: sha256Hex([]byte(testGlabArchive))}
	missingDirectory := filepath.Join(t.TempDir(), "missing")
	err := (BuildxBuilder{SourceClient: testGlabSource(&artifact)}).downloadGlabArchive(context.Background(), missingDirectory, artifact)
	var classified *ClassifiedError
	if !errors.As(err, &classified) || classified.Class != FailureInfrastructure || classified.Code != "source_storage_unavailable" || classified.Stage != "source_store" {
		t.Fatalf("storage classification = %#v (%v), want infrastructure/source_storage_unavailable/source_store", classified, err)
	}
}

func TestBuildxBuilderRejectsGlabChecksumBeforeBuildx(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(response http.ResponseWriter, _ *http.Request) {
		_, _ = response.Write([]byte("archive"))
	}))
	defer server.Close()
	binary := filepath.Join(t.TempDir(), "docker")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	artifact := Artifact{BuildKey: strings.Repeat("b", 64), Tool: "gitlab-cli", Version: "1.116.0", SourceIdentity: "release", SourceURL: server.URL + "/glab.tar.gz", Integrity: strings.Repeat("a", 64), Platform: "linux/amd64", BaseImage: "sha256:" + strings.Repeat("c", 64), RecipeRevision: CurrentRecipeRevision}
	_, _, err := (BuildxBuilder{DockerBinary: binary, SourceClient: server.Client(), OwnerScope: "installation"}).Build(context.Background(), artifact)
	var classified *ClassifiedError
	if !errors.As(err, &classified) || classified.Class != FailureIntegrity || classified.Code != "source_integrity_mismatch" {
		t.Fatalf("checksum classification = %#v (%v), want integrity/source_integrity_mismatch", classified, err)
	}
}

func TestGlabSourceTransportAndRetryableStatusesAreInfrastructure(t *testing.T) {
	for _, test := range []struct {
		name      string
		status    int
		transport error
	}{
		{name: "rate limited", status: http.StatusTooManyRequests},
		{name: "upstream failure", status: http.StatusBadGateway},
		{name: "transport failure", transport: errors.New("temporary network failure")},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				if test.transport != nil {
					return nil, test.transport
				}
				return &http.Response{StatusCode: test.status, Status: http.StatusText(test.status), Body: io.NopCloser(strings.NewReader("unavailable")), Header: make(http.Header)}, nil
			})}
			artifact := Artifact{SourceURL: "https://example.invalid/glab.tar.gz", Integrity: strings.Repeat("a", 64)}
			err := (BuildxBuilder{SourceClient: client}).downloadGlabArchive(context.Background(), t.TempDir(), artifact)
			var classified *ClassifiedError
			if !errors.As(err, &classified) || classified.Class != FailureInfrastructure || classified.Code != "source_unavailable" {
				t.Fatalf("classification = %#v (%v), want infrastructure/source_unavailable", classified, err)
			}
		})
	}
}

func TestBuildxBuilderCancellationReapsPluginProcessGroup(t *testing.T) {
	directory := t.TempDir()
	binary := filepath.Join(directory, "docker")
	ready := filepath.Join(directory, "ready")
	script := `#!/bin/sh
if [ "$1 $2" = "buildx build" ]; then
  trap '' TERM
  (trap '' TERM; touch "$PANDBOX_TEST_READY"; sleep 60) &
  wait
fi
exit 0
`
	if err := os.WriteFile(binary, []byte(localDockerFixtureScript(script)), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PANDBOX_TEST_READY", ready)
	artifact := Artifact{BuildKey: strings.Repeat("b", 64), Tool: "gitlab-cli", Version: "1.116.0", SourceIdentity: "release", SourceURL: "https://example.invalid/glab.tar.gz", Integrity: strings.Repeat("a", 64), Platform: "linux/amd64", BaseImage: "base@sha256:" + strings.Repeat("c", 64), RecipeRevision: CurrentRecipeRevision}
	sourceClient := testGlabSource(&artifact)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, _, err := (BuildxBuilder{DockerBinary: binary, SourceClient: sourceClient, OwnerScope: "installation"}).Build(ctx, artifact)
		done <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, err := os.Stat(ready); err == nil {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("plugin fixture did not start")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("build did not stop after cancellation")
	}
}

func TestOwnedCommandReapsPluginAfterWrapperExits(t *testing.T) {
	directory := t.TempDir()
	escaped := filepath.Join(directory, "escaped")
	command := exec.Command("/bin/sh", "-c", `(sleep 2; touch "$PANDBOX_TEST_ESCAPED") & exit 0`)
	command.Env = append(os.Environ(), "PANDBOX_TEST_ESCAPED="+escaped)
	if _, err := runOwnedCommand(context.Background(), command); err == nil {
		t.Fatal("wrapper with inherited output pipe unexpectedly completed cleanly")
	}
	time.Sleep(1200 * time.Millisecond)
	if _, err := os.Stat(escaped); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("plugin child survived its completed build attempt: %v", err)
	}
}

func TestOwnedCommandCancellationReapsChildAfterWrapperExits(t *testing.T) {
	directory := t.TempDir()
	heartbeat := filepath.Join(directory, "heartbeat")
	child := filepath.Join(directory, "child.sh")
	if err := os.WriteFile(child, []byte("#!/bin/sh\ntrap '' TERM\nwhile :; do date +%s%N > \"$PANDBOX_TEST_HEARTBEAT\"; sleep .01; done\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	command := exec.Command("/bin/sh", "-c", `"$1" >/dev/null 2>&1 & wait`, "pandbox-parent", child)
	command.Env = append(os.Environ(), "PANDBOX_TEST_HEARTBEAT="+heartbeat)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := runOwnedCommand(ctx, command)
		done <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, err := os.Stat(heartbeat); err == nil {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("child process did not start")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled command error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled command did not finish")
	}
	before, err := os.ReadFile(heartbeat)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(80 * time.Millisecond)
	after, err := os.ReadFile(heartbeat)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatal("child continued producing side effects after runOwnedCommand returned")
	}
}

func TestBuildxBuilderCancellationRemovesOnlyItsAttemptSmokeContainer(t *testing.T) {
	directory := t.TempDir()
	binary, trace, ready := filepath.Join(directory, "docker"), filepath.Join(directory, "trace"), filepath.Join(directory, "ready")
	digest := "sha256:" + strings.Repeat("d", 64)
	script := `#!/bin/sh
printf '%s\n' "$*" >> "$PANDBOX_TEST_TRACE"
if [ "$1 $2" = "buildx build" ]; then
  while [ "$#" -gt 0 ]; do
    if [ "$1" = "--metadata-file" ]; then shift; printf '{"containerimage.digest":"%s"}' "$PANDBOX_TEST_DIGEST" > "$1"; break; fi
    shift
  done
fi
if [ "$1" = "run" ]; then
  while [ "$#" -gt 0 ]; do
    if [ "$1" = "--cidfile" ]; then shift; printf '%s\n' 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' > "$1"; break; fi
    shift
  done
  trap '' TERM
  touch "$PANDBOX_TEST_READY"
  sleep 60
fi
if [ "$1 $2" = "container inspect" ]; then
  printf '{"io.pandbox.tool-smoke":"true","io.pandbox.tool-owner":"installation","io.pandbox.tool-build-key":"%s","io.pandbox.tool-attempt":"%s","io.pandbox.tool-claimant":"","io.pandbox.tool-generation":"0"}\n' "$PANDBOX_TEST_BUILD_KEY" "$PANDBOX_TEST_ATTEMPT"
fi
exit 0
`
	if err := os.WriteFile(binary, []byte(localDockerFixtureScript(script)), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PANDBOX_TEST_TRACE", trace)
	t.Setenv("PANDBOX_TEST_READY", ready)
	t.Setenv("PANDBOX_TEST_DIGEST", digest)
	artifact := Artifact{BuildKey: strings.Repeat("b", 64), Tool: "gitlab-cli", Version: "1.116.0", SourceIdentity: "release", SourceURL: "https://example.invalid/glab.tar.gz", Integrity: strings.Repeat("a", 64), Platform: "linux/amd64", BaseImage: "base@sha256:" + strings.Repeat("c", 64), RecipeRevision: CurrentRecipeRevision}
	sourceClient := testGlabSource(&artifact)
	t.Setenv("PANDBOX_TEST_BUILD_KEY", artifact.BuildKey)
	t.Setenv("PANDBOX_TEST_ATTEMPT", buildAttemptIdentity(artifact))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, _, err := (BuildxBuilder{DockerBinary: binary, SourceClient: sourceClient, OwnerScope: "installation"}).Build(ctx, artifact)
		done <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, err := os.Stat(ready); err == nil {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("smoke fixture did not start")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("canceled smoke did not finish")
	}
	commands, err := os.ReadFile(trace)
	if err != nil {
		t.Fatal(err)
	}
	smokeName := "pandbox-tool-smoke-" + buildAttemptIdentity(artifact)[:32]
	if !strings.Contains(string(commands), "run --name "+smokeName) {
		t.Fatalf("smoke did not use its attempt-scoped name:\n%s", commands)
	}
	if strings.Count(string(commands), "rm -f aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa") != 1 {
		t.Fatalf("smoke cleanup did not target its exact container ID:\n%s", commands)
	}
	if strings.Contains(string(commands), "prune") {
		t.Fatalf("cleanup used a global Docker operation:\n%s", commands)
	}
}

func TestBuildxBuilderSmokeIdentityDiffersAcrossLeaseAttempts(t *testing.T) {
	artifact := Artifact{BuildKey: strings.Repeat("b", 64), Claimant: "worker-a", Generation: 3}
	first := buildAttemptIdentity(artifact)
	artifact.Claimant, artifact.Generation = "worker-b", 4
	second := buildAttemptIdentity(artifact)
	if first == second {
		t.Fatalf("different lease attempts share identity %q", first)
	}
}

func TestCleanupSmokeContainerDiscoversAcceptedAttemptWithoutCID(t *testing.T) {
	directory := t.TempDir()
	binary := filepath.Join(directory, "docker")
	trace := filepath.Join(directory, "trace")
	containerID := strings.Repeat("a", 64)
	artifact := Artifact{BuildKey: strings.Repeat("b", 64), Claimant: "worker-a", Generation: 7}
	script := `#!/bin/sh
printf '%s\n' "$*" >> "$PANDBOX_TEST_TRACE"
case "$1 $2" in
  "ps -aq") printf '%s\n' "$PANDBOX_TEST_CONTAINER" ;;
  "container inspect") printf '{"io.pandbox.tool-smoke":"true","io.pandbox.tool-owner":"installation","io.pandbox.tool-build-key":"%s","io.pandbox.tool-attempt":"%s","io.pandbox.tool-claimant":"worker-a","io.pandbox.tool-generation":"7"}\n' "$PANDBOX_TEST_BUILD_KEY" "$PANDBOX_TEST_ATTEMPT" ;;
esac
`
	if err := os.WriteFile(binary, []byte(localDockerFixtureScript(script)), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PANDBOX_TEST_TRACE", trace)
	t.Setenv("PANDBOX_TEST_CONTAINER", containerID)
	t.Setenv("PANDBOX_TEST_BUILD_KEY", artifact.BuildKey)
	t.Setenv("PANDBOX_TEST_ATTEMPT", buildAttemptIdentity(artifact))
	removed, err := cleanupSmokeContainer(binary, filepath.Join(directory, "missing.cid"), "installation", artifact)
	if err != nil || !removed {
		t.Fatalf("cleanup result: removed=%t err=%v", removed, err)
	}
	commands, err := os.ReadFile(trace)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(commands), "rm -f "+containerID) {
		t.Fatalf("accepted smoke container was not recovered by exact ID:\n%s", commands)
	}
}

func TestCleanupStaleSmokeContainersRecoversPreviousWorkerAttempt(t *testing.T) {
	directory := t.TempDir()
	binary := filepath.Join(directory, "docker")
	trace := filepath.Join(directory, "trace")
	containerID := strings.Repeat("c", 64)
	current := Artifact{BuildKey: strings.Repeat("d", 64), Claimant: "worker-b", Generation: 2}
	previous := current
	previous.Claimant, previous.Generation = "worker-a", 1
	script := `#!/bin/sh
printf '%s\n' "$*" >> "$PANDBOX_TEST_TRACE"
case "$1 $2" in
  "ps -aq") printf '%s\n' "$PANDBOX_TEST_CONTAINER" ;;
  "container inspect") printf '{"io.pandbox.tool-smoke":"true","io.pandbox.tool-owner":"installation","io.pandbox.tool-build-key":"%s","io.pandbox.tool-attempt":"%s","io.pandbox.tool-claimant":"worker-a","io.pandbox.tool-generation":"1"}\n' "$PANDBOX_TEST_BUILD_KEY" "$PANDBOX_TEST_ATTEMPT" ;;
esac
`
	if err := os.WriteFile(binary, []byte(localDockerFixtureScript(script)), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PANDBOX_TEST_TRACE", trace)
	t.Setenv("PANDBOX_TEST_CONTAINER", containerID)
	t.Setenv("PANDBOX_TEST_BUILD_KEY", current.BuildKey)
	t.Setenv("PANDBOX_TEST_ATTEMPT", buildAttemptIdentity(previous))
	if err := cleanupStaleSmokeContainers(context.Background(), binary, "installation", current); err != nil {
		t.Fatal(err)
	}
	commands, err := os.ReadFile(trace)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(commands), "rm -f "+containerID) {
		t.Fatalf("replacement worker did not reap the previous verified attempt:\n%s", commands)
	}
}

type blockingProvider struct{ entered, release chan struct{} }

func (p *blockingProvider) Tool() string { return "codex" }
func (p *blockingProvider) Discover(ctx context.Context) ([]Release, string, error) {
	close(p.entered)
	select {
	case <-p.release:
		return nil, "", nil
	case <-ctx.Done():
		return nil, "", ctx.Err()
	}
}

type blockingRegistry struct{ provider *blockingProvider }

func (b blockingRegistry) Registry(ctx context.Context) ([]MiseRegistryEntry, error) {
	_, _, err := b.provider.Discover(ctx)
	return nil, err
}
func (blockingRegistry) Versions(context.Context, MiseRegistryEntry) (MiseVersionSnapshot, error) {
	return MiseVersionSnapshot{}, nil
}
func (blockingRegistry) FreezeInput(context.Context, []environment.Tool, string) (MiseFrozenInput, error) {
	return MiseFrozenInput{}, nil
}
func (*queueRepository) ReadComponentCatalog(context.Context, ComponentCatalogKey) (ComponentCatalog, error) {
	return ComponentCatalog{}, ErrComponentCatalogAbsent
}
func (*queueRepository) PublishMiseRegistry(context.Context, []MiseRegistryEntry, time.Time) error {
	return nil
}
func (*queueRepository) RequestComponentCatalog(context.Context, ComponentCatalogKey, CatalogRequest, time.Time) (ComponentCatalog, error) {
	return ComponentCatalog{}, nil
}

type queueRepository struct {
	workerRepositoryStub
	claimed chan struct{}
	once    sync.Once
}

func (r *queueRepository) ClaimArtifact(context.Context, string, time.Duration) (Artifact, bool, error) {
	r.once.Do(func() { close(r.claimed) })
	return Artifact{}, false, nil
}

func TestBuildxPreflightRequiresWritableStateAndNativeDockerDriver(t *testing.T) {
	root := t.TempDir()
	docker := filepath.Join(root, "docker")
	t.Setenv("BUILDX_CONFIG", filepath.Join(root, "state"))
	t.Setenv("DOCKER_CONFIG", "/does/not/exist")
	for _, tc := range []struct{ name, body, code string }{
		{"docker", "printf 'Driver:        docker\n'", ""},
		{"unreachable", "echo 'Cannot connect to the Docker daemon' >&2;exit 1", "build_dependency_unavailable"},
		{"missing driver", "printf 'Name: default\n'", "builder_inspect_unavailable"},
		{"container driver", "printf 'Driver: docker-container\n'", "buildx_driver_unsupported"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(docker, []byte("#!/bin/sh\nif [ \"$1\" = info ]; then printf '%s\\n' '{\"ID\":\"test-engine\",\"OSType\":\"linux\",\"Architecture\":\"amd64\"}'; exit 0; fi\n"+tc.body+"\n"), 0700); err != nil {
				t.Fatal(err)
			}
			err := (BuildxBuilder{DockerBinary: docker}).Preflight(t.Context())
			if tc.code == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			f := classifyFailure(err, "", Artifact{})
			if f.Code != tc.code {
				t.Fatalf("failure=%+v", f)
			}
		})
	}
}

func TestFailureDetailsAreBoundedAndRedacted(t *testing.T) {
	if got := sanitizeFailureDetails("request failed authorization: bearer-secret"); got != "details redacted" {
		t.Fatalf("secret details=%q", got)
	}
	if got := sanitizeFailureDetails(strings.Repeat("x", 5000)); len(got) != 4096 {
		t.Fatalf("bounded details length=%d", len(got))
	}
}

func TestClassifiedFailurePreservesProcessExitCode(t *testing.T) {
	command := exec.Command("sh", "-c", "exit 23")
	err := command.Run()
	failure := classifyFailure(&ClassifiedError{
		Class: FailureBuild, Code: "buildx_failed", Stage: "build", Message: "tool build failed", Err: err,
	}, "build", Artifact{})
	if failure.ExitCode == nil || *failure.ExitCode != 23 {
		t.Fatalf("exit code = %v, want 23", failure.ExitCode)
	}
}

func TestBuildxDependencyFailureClassification(t *testing.T) {
	tests := []struct {
		name   string
		output string
		want   bool
	}{
		{name: "registry refused connection", output: "failed to push: dial tcp 192.0.2.1:5443: connect: connection refused", want: true},
		{name: "registry temporary status", output: "unexpected status from POST request: 503 Service Unavailable", want: true},
		{name: "source DNS failure", output: "failed to resolve source metadata: lookup registry.example: no such host", want: true},
		{name: "deterministic checksum failure", output: "sha256sum: WARNING: 1 computed checksum did NOT match", want: false},
		{name: "recipe syntax failure", output: "Dockerfile parse error on line 12: unknown instruction", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := buildxDependencyFailure([]byte(test.output)); got != test.want {
				t.Fatalf("buildxDependencyFailure() = %t, want %t", got, test.want)
			}
		})
	}
}

func TestBuildxBuilderClassifiesRegistryOutageAsInfrastructure(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "docker")
	script := `#!/bin/sh
if [ "$1 $2" = "buildx build" ]; then
  echo 'failed to solve: dial tcp upstream.example:443: connect: connection refused' >&2
  exit 1
fi
exit 0
`
	if err := os.WriteFile(binary, []byte(localDockerFixtureScript(script)), 0o700); err != nil {
		t.Fatal(err)
	}
	artifact := Artifact{BuildKey: strings.Repeat("d", 64), Tool: "gitlab-cli", Version: "1.116.0", SourceIdentity: "release", SourceURL: "https://example.invalid/glab.tar.gz", Integrity: strings.Repeat("a", 64), Platform: "linux/amd64", BaseImage: "sha256:" + strings.Repeat("c", 64), RecipeRevision: CurrentRecipeRevision}
	sourceClient := testGlabSource(&artifact)
	_, _, err := (BuildxBuilder{DockerBinary: binary, SourceClient: sourceClient, OwnerScope: "installation"}).Build(context.Background(), artifact)
	var classified *ClassifiedError
	if !errors.As(err, &classified) {
		t.Fatalf("Build() error = %v, want ClassifiedError", err)
	}
	if classified.Class != FailureInfrastructure || classified.Code != "build_dependency_unavailable" {
		t.Fatalf("registry outage classification = %s/%s, want infrastructure/registry_unavailable", classified.Class, classified.Code)
	}
}

func TestFailedPreflightNeverExecutesArtifact(t *testing.T) {
	repo := &dependencyBudgetRepository{artifact: Artifact{BuildKey: strings.Repeat("a", 64), CycleDeadline: time.Now().Add(time.Minute), Status: ArtifactBuilding, Generation: 1}}
	worker, err := NewWorker(repo, []ReleaseProvider{providerStub{}}, preflightBuilder{err: &ClassifiedError{Class: FailureConfiguration, Code: "buildx_state_read_only", Stage: "builder_preflight", Message: "Buildx state is read-only"}}, WorkerConfig{Service: ServiceConfig{BaseImage: "base"}})
	if err != nil {
		t.Fatal(err)
	}
	if err = worker.BuildOne(context.Background()); err == nil || repo.deferred != 1 || repo.started != 0 {
		t.Fatalf("err=%v blocked=%d executions=%d", err, repo.deferred, repo.started)
	}
}

type dependencyBudgetRepository struct {
	workerRepositoryStub
	artifact          Artifact
	deferred, started int
	deferredFailure   Failure
}

func (r *dependencyBudgetRepository) ClaimArtifact(context.Context, string, time.Duration) (Artifact, bool, error) {
	return r.artifact, true, nil
}
func (r *dependencyBudgetRepository) StartArtifactExecution(context.Context, Artifact, time.Time) (Artifact, bool, error) {
	r.started++
	return r.artifact, true, nil
}
func (r *dependencyBudgetRepository) DeferArtifactDependency(_ context.Context, _ Artifact, failure Failure, _ time.Time) (bool, error) {
	r.deferred++
	r.deferredFailure = failure
	return true, nil
}

type preflightBuilder struct{ err error }

func (b preflightBuilder) Preflight(context.Context) error { return b.err }

func (preflightBuilder) Build(context.Context, Artifact) (string, string, error) {
	return "", "", errors.New("build must not run")
}

type workerRepositoryStub struct{}

func (workerRepositoryStub) PublishCoreMetadata(context.Context, string, []Release) error {
	return nil
}
func (workerRepositoryStub) ClaimArtifact(context.Context, string, time.Duration) (Artifact, bool, error) {
	return Artifact{}, false, nil
}
func (workerRepositoryStub) AdvanceArtifact(context.Context, string, string, int64, string, string) (bool, error) {
	return true, nil
}
func (workerRepositoryStub) FreezeArtifactBuildInput(_ context.Context, _ string, _ string, _ int64, input []byte, digest string) (Artifact, bool, error) {
	return Artifact{BuildInput: input, BuildInputDigest: digest}, true, nil
}
func (workerRepositoryStub) CompleteArtifact(context.Context, string, string, int64, string, string) (bool, error) {
	return true, nil
}
func (workerRepositoryStub) FailArtifact(context.Context, string, string, int64, string) (bool, error) {
	return true, nil
}
func (workerRepositoryStub) EnsureArtifact(context.Context, Artifact, int) (Artifact, bool, error) {
	return Artifact{}, false, nil
}

type providerStub struct{}

func (providerStub) Tool() string                                        { return "codex" }
func (providerStub) Discover(context.Context) ([]Release, string, error) { return nil, "", nil }

type builderStub struct{}

func (builderStub) Build(context.Context, Artifact) (string, string, error) { return "", "", nil }

type cleanupRepository struct {
	workerRepositoryStub
	artifact       Artifact
	completed      bool
	deferred       bool
	deferredDelay  time.Duration
	deferredReason string
	blocked        int
}

func (r *cleanupRepository) DeferArtifactCleanup(_ context.Context, key string, generation, attempts int64, delay time.Duration, failure string) (bool, error) {
	if key != r.artifact.BuildKey || generation != r.artifact.Generation || attempts != r.artifact.CleanupAttempts || r.completed {
		return false, nil
	}
	r.deferred = true
	r.deferredDelay = delay
	r.deferredReason = failure
	r.artifact.CleanupAttempts++
	return true, nil
}

func (r *cleanupRepository) BlockArtifactCleanup(_ context.Context, observed Artifact, failure string) (bool, error) {
	if observed.BuildKey != r.artifact.BuildKey || observed.Generation != r.artifact.Generation || observed.CleanupAttempts != r.artifact.CleanupAttempts || !r.artifact.CleanupPending {
		return false, nil
	}
	r.blocked++
	r.artifact.CleanupPending, r.artifact.CleanupBlocked, r.artifact.CleanupFailure = false, true, failure
	r.artifact.CleanupAttempts++
	return true, nil
}

func (r *cleanupRepository) ArtifactCleanupCandidate(context.Context) (Artifact, bool, error) {
	return r.artifact, !r.completed && r.artifact.CleanupPending, nil
}

func (r *cleanupRepository) CompleteArtifactCleanup(_ context.Context, key string, generation int64) (bool, error) {
	if key != r.artifact.BuildKey || generation != r.artifact.Generation || r.artifact.Status != ArtifactFailed {
		return false, nil
	}
	r.completed = true
	r.artifact.CleanupPending = false
	return true, nil
}

type cleanupBuilder struct {
	failures int
	calls    int
}

type capabilityRetryRepository struct {
	workerRepositoryStub
	artifact          Artifact
	claimed           bool
	completed         bool
	completedEvidence string
}

func (r *capabilityRetryRepository) ClaimArtifactCapabilityRetry(context.Context, string, time.Duration) (Artifact, bool, error) {
	if r.claimed {
		return Artifact{}, false, nil
	}
	r.claimed = true
	return r.artifact, true, nil
}

func (r *capabilityRetryRepository) CompleteArtifactCapabilityRetry(_ context.Context, key, claimant string, generation int64, evidence string, _ time.Duration) (bool, error) {
	if key != r.artifact.BuildKey || claimant != "worker" || generation != r.artifact.CapabilityRetryGeneration {
		return false, nil
	}
	r.completed, r.completedEvidence = true, evidence
	return true, nil
}

func (r *capabilityRetryRepository) DeferArtifactCapabilityRetry(context.Context, string, string, int64, time.Duration, string) (bool, error) {
	return true, nil
}

type capabilityRetryBuilder struct {
	evidence     string
	buildCalls   int
	reprobeCalls int
}

func (b *capabilityRetryBuilder) Build(context.Context, Artifact) (string, string, error) {
	b.buildCalls++
	return "", "", errors.New("build must not run for capability retry")
}

func (b *capabilityRetryBuilder) ReprobeCapabilities(context.Context, Artifact) (string, error) {
	b.reprobeCalls++
	return b.evidence, nil
}

type fairCapabilityRetryRepository struct {
	workerRepositoryStub
	retryArtifact   Artifact
	buildArtifact   Artifact
	retryClaims     int
	buildClaims     int
	completedBuilds int
}

func (r *fairCapabilityRetryRepository) ClaimArtifactCapabilityRetry(context.Context, string, time.Duration) (Artifact, bool, error) {
	r.retryClaims++
	value := r.retryArtifact
	value.CapabilityRetryClaimant = "worker"
	value.CapabilityRetryGeneration = int64(r.retryClaims)
	return value, true, nil
}

func (r *fairCapabilityRetryRepository) CompleteArtifactCapabilityRetry(_ context.Context, _ string, claimant string, _ int64, _ string, _ time.Duration) (bool, error) {
	return claimant == "worker", nil
}

func (r *fairCapabilityRetryRepository) DeferArtifactCapabilityRetry(context.Context, string, string, int64, time.Duration, string) (bool, error) {
	return true, nil
}

func (r *fairCapabilityRetryRepository) ClaimArtifact(context.Context, string, time.Duration) (Artifact, bool, error) {
	r.buildClaims++
	if r.buildClaims > 1 {
		return Artifact{}, false, nil
	}
	return r.buildArtifact, true, nil
}

func (r *fairCapabilityRetryRepository) CompleteArtifact(context.Context, string, string, int64, string, string) (bool, error) {
	r.completedBuilds++
	return true, nil
}

type fairCapabilityRetryBuilder struct {
	retryEvidence string
	buildImage    string
	buildEvidence string
	reprobeCalls  int
	buildCalls    int
}

func (b *fairCapabilityRetryBuilder) ReprobeCapabilities(context.Context, Artifact) (string, error) {
	b.reprobeCalls++
	return b.retryEvidence, nil
}

func (b *fairCapabilityRetryBuilder) Build(context.Context, Artifact) (string, string, error) {
	b.buildCalls++
	return b.buildImage, b.buildEvidence, nil
}

func (b *cleanupBuilder) Build(context.Context, Artifact) (string, string, error) {
	return "", "", errors.New("build must not run while cleanup is pending")
}

func (b *cleanupBuilder) CleanupArtifactResources(context.Context, Artifact) error {
	b.calls++
	if b.failures > 0 {
		b.failures--
		return errors.New("docker unavailable")
	}
	return nil
}
