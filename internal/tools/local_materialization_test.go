package tools

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
)

func localTestImage(image string) artifact.LocalImage {
	return artifact.LocalImage{EngineID: "test-engine", ImageID: image, Platform: "linux/amd64"}
}

func proofLocalTest(raw string) artifact.LocalImage {
	p, _ := ParseArtifactEvidence(raw)
	return p.LocalImage
}

// Adds only the Engine/local-export contract to existing command fixtures. Their
// original process cancellation, probes and error branches still execute.
func localDockerFixtureScript(script string) string {
	return `#!/bin/sh
if [ "$1" = info ] || [ "$1 $2" = "image inspect" ]; then if [ -n "${PANDBOX_TEST_TRACE:-}" ]; then printf '%s\n' "$*" >> "$PANDBOX_TEST_TRACE"; fi; fi
if [ "$1 $2" = "buildx inspect" ]; then printf "Driver: docker\n"; exit 0; fi
if [ "$1" = info ]; then printf '%s\n' '{"ID":"test-engine","OSType":"linux","Architecture":"x86_64","NCPU":1}'; exit 0; fi
if [ "$1 $2" = 'image inspect' ]; then
 for arg in "$@"; do last="$arg"; done
 case "$last" in
 pandbox-build-base:*|pandbox-build-prerequisite:*) printf 'No such image\n' >&2; exit 1;;
 sha256:*) printf '{"Id":"%s","Os":"linux","Architecture":"amd64"}\n' "$last";;
 *) cat "$(dirname "$0")/local-image-fixture.json";;
 esac
 exit 0
fi
fixture_capture(){
 fixture_metadata=''; fixture_owner=''; fixture_attempt=''; fixture_key=''; fixture_input=''
 while [ "$#" -gt 0 ]; do
  case "$1" in
   --metadata-file) shift; fixture_metadata="$1";;
   --label) shift; case "$1" in
    io.pandbox.artifact-owner=*) fixture_owner="${1#*=}";;
    io.pandbox.artifact-attempt=*) fixture_attempt="${1#*=}";;
    io.pandbox.artifact-build-key=*) fixture_key="${1#*=}";;
    io.pandbox.artifact-input=*) fixture_input="${1#*=}";;
   esac;;
  esac
  shift
 done
 fixture_id="${PANDBOX_TEST_DIGEST:-sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd}"
 printf '{"Id":"%s","Os":"linux","Architecture":"amd64","Config":{"Labels":{"io.pandbox.artifact-owner":"%s","io.pandbox.artifact-attempt":"%s","io.pandbox.artifact-build-key":"%s","io.pandbox.artifact-input":"%s"}}}\n' "$fixture_id" "$fixture_owner" "$fixture_attempt" "$fixture_key" "$fixture_input" > "$(dirname "$0")/local-image-fixture.json"
 trap 'if [ -n "$fixture_metadata" ]; then printf "{\"containerimage.config.digest\":\"%s\",\"containerimage.digest\":\"sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee\"}\n" "$fixture_id" > "$fixture_metadata"; fi' EXIT
}
if [ "$1 $2" = 'buildx build' ]; then fixture_capture "$@"; fi
` + strings.TrimPrefix(script, "#!/bin/sh\n")
}

func TestLocalMaterializationRetryUsesConfirmedSolveOutcome(t *testing.T) {
	for _, tc := range []struct {
		name, message string
		finished      bool
	}{
		{"upstream recovered", "ERROR: failed to solve: failed to resolve source metadata: dial tcp: connection refused", true},
		{"HTTP source recovered", "ERROR: failed to solve: failed to compute cache key: failed to load cache key: invalid response status 503", true},
		{"upstream interrupted transfer", "ERROR: failed to solve: failed to resolve source metadata: unexpected EOF", true},
		{"upstream timeout", "ERROR: failed to solve: failed to compute cache key: failed to load cache key: context deadline exceeded", true},
		{"Solve outcome unknown", "ERROR: failed to solve: unexpected EOF", false},
		{"recipe completed", "ERROR: failed to solve: process did not complete successfully: exit code: 23", true},
		{"Engine connection lost", "ERROR: failed to solve: rpc error: code = Unavailable desc = error reading from server: unexpected EOF", false},
		{"client outcome unknown", "ERROR: connection refused before a Solve result", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			binary := filepath.Join(dir, "docker")
			trace := filepath.Join(dir, "dispatches")
			t.Setenv("PANDBOX_TEST_TRACE", trace)
			t.Setenv("PANDBOX_TEST_SOLVE_ERROR", tc.message)
			prefix := `#!/bin/sh
if [ "$1 $2" = 'image inspect' ]; then
 for arg in "$@"; do last="$arg"; done
 case "$last" in pandbox-build-base:*) printf 'No such image\n' >&2; exit 1;; esac
 if [ ! -f "$(dirname "$0")/local-image-fixture.json" ]; then printf 'No such image\n' >&2; exit 1; fi
fi
`
			body := `#!/bin/sh
if [ "$1 $2" = 'buildx build' ]; then
 printf 'dispatch\n' >> "$PANDBOX_TEST_TRACE"
 if [ ! -f "$(dirname "$0")/recovered" ]; then
  rm -f "$(dirname "$0")/local-image-fixture.json"
  fixture_metadata=''
  printf '%s\n' "$PANDBOX_TEST_SOLVE_ERROR" >&2
  exit 1
 fi
fi
exit 0
`
			script := prefix + strings.TrimPrefix(localDockerFixtureScript(body), "#!/bin/sh\n")
			if err := os.WriteFile(binary, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			b := BuildxBuilder{DockerBinary: binary, OwnerScope: "recovery-test"}
			a := Artifact{BuildKey: strings.Repeat("a", 64), BuildInputDigest: strings.Repeat("b", 64), Platform: "linux/amd64", Generation: 1, Claimant: "first"}
			var saved *MaterializationAttempt
			ctx := context.WithValue(t.Context(), materializationSinkKey{}, materializationSink(func(attempt *MaterializationAttempt) error {
				raw, err := json.Marshal(attempt)
				if err != nil {
					return err
				}
				return json.Unmarshal(raw, &saved)
			}))
			if _, err := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: dir, Arguments: nil}); err == nil {
				t.Fatal("failure fixture succeeded")
			}
			if saved == nil || saved.Finished != tc.finished {
				t.Fatalf("wrong durable completion: %+v", saved)
			}
			a.Attempt = saved
			a.Status = ArtifactFailed
			cleanupErr := b.cleanupUnpublishedAttempt(ctx, a)
			if tc.finished && cleanupErr != nil {
				t.Fatalf("completed failure blocked cleanup/explicit Retry: %v", cleanupErr)
			}
			if !tc.finished && cleanupErr == nil {
				t.Fatal("unknown outcome was declared cleaned")
			}
			if err := os.WriteFile(filepath.Join(dir, "recovered"), nil, 0600); err != nil {
				t.Fatal(err)
			}
			a.Generation++
			a.Claimant = "replacement"
			a.Status = ArtifactBuilding
			next, err := prepareMaterializationAttempt(ctx, b, a)
			if err != nil {
				t.Fatal(err)
			}
			a.Attempt = next
			local, retryErr := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: dir, Arguments: nil})
			calls, err := os.ReadFile(trace)
			if err != nil {
				t.Fatal(err)
			}
			if tc.finished {
				if retryErr != nil || local.Validate() != nil || strings.Count(string(calls), "dispatch\n") != 2 {
					t.Fatalf("recovery did not rebuild and verify: %+v %v %s", local, retryErr, calls)
				}
			} else if retryErr == nil || strings.Count(string(calls), "dispatch\n") != 1 {
				t.Fatalf("unknown outcome dispatched a duplicate: %v %s", retryErr, calls)
			}
		})
	}
}

type verificationRecoveryRepository struct {
	workerRepositoryStub
	claims, reads, finishes      int
	attempts                     int64
	blocking                     string
	readDeadline, finishDeadline bool
	savedFailure                 *Failure
}

func (r *verificationRecoveryRepository) ArtifactVerificationCandidate(ctx context.Context) (Artifact, bool, error) {
	r.reads++
	_, r.readDeadline = ctx.Deadline()
	if r.blocking == "read" {
		<-ctx.Done()
		return Artifact{}, false, ctx.Err()
	}
	attempts := r.attempts
	if attempts == 0 {
		attempts = 1
	}
	return Artifact{BuildKey: "verify", Status: ArtifactReady, VerificationAttempts: attempts}, true, nil
}
func (r *verificationRecoveryRepository) FinishArtifactVerification(ctx context.Context, a Artifact, f *Failure) (bool, error) {
	r.finishes++
	_, r.finishDeadline = ctx.Deadline()
	r.savedFailure = f
	if r.blocking == "finish" {
		<-ctx.Done()
		return false, ctx.Err()
	}
	return true, nil
}
func (r *verificationRecoveryRepository) ClaimArtifact(context.Context, string, time.Duration) (Artifact, bool, error) {
	r.claims++
	return Artifact{}, false, nil
}

type verificationRecoveryBuilder struct {
	builderStub
	blocking bool
	calls    int
	deadline bool
}

func (b *verificationRecoveryBuilder) VerifyArtifact(ctx context.Context, _ Artifact) error {
	b.calls++
	_, b.deadline = ctx.Deadline()
	if b.blocking {
		<-ctx.Done()
		return ctx.Err()
	}
	return &ClassifiedError{Class: FailureInfrastructure, Code: "engine_unavailable", Message: "Temporary Engine outage"}
}
func TestLocalVerificationSharesWorkerSlotsAndBoundsEveryBoundary(t *testing.T) {
	for _, phase := range []string{"read", "inspect", "finish", "retry"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := &verificationRecoveryRepository{blocking: phase}
				b := &verificationRecoveryBuilder{blocking: phase == "inspect"}
				w, err := NewWorker(r, []ReleaseProvider{providerStub{}}, b, WorkerConfig{Service: ServiceConfig{BaseImage: "base"}, BuildTimeout: time.Second})
				if err != nil {
					t.Fatal(err)
				}
				err = w.BuildOne(t.Context())
				if err == nil {
					t.Fatal("outage reported success")
				}
				if !r.readDeadline {
					t.Fatal("Mongo read has no deadline")
				}
				if phase != "read" && (!b.deadline || !r.finishDeadline) {
					t.Fatal("Docker or Mongo completion has no deadline")
				}
				if phase == "inspect" && (r.savedFailure == nil || r.savedFailure.Class != FailureInfrastructure || !errors.Is(err, context.DeadlineExceeded)) {
					t.Fatalf("timeout became missing-image proof: %v %+v", err, r.savedFailure)
				}
				for range 3 {
					_ = w.BuildOne(t.Context())
				}
				if r.claims == 0 || r.reads > 2 {
					t.Fatalf("verification starved the queue: reads=%d claims=%d", r.reads, r.claims)
				}
			})
		})
	}
}

func TestLocalVerificationExhaustedReservationDoesNotDispatchDocker(t *testing.T) {
	r := &verificationRecoveryRepository{attempts: ArtifactMaxAttempts + 1}
	b := &verificationRecoveryBuilder{}
	w, err := NewWorker(r, []ReleaseProvider{providerStub{}}, b, WorkerConfig{Service: ServiceConfig{BaseImage: "base"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.BuildOne(t.Context()); err == nil {
		t.Fatal("exhausted verification reported success")
	}
	if b.calls != 0 || r.finishes != 1 || r.savedFailure == nil || r.savedFailure.Class != FailureInfrastructure || r.savedFailure.Code != "artifact_verification_retry_exhausted" {
		t.Fatalf("crashed last reservation dispatched again: calls=%d failure=%+v", b.calls, r.savedFailure)
	}
}

// Models the Docker state left when normal defer cleanup did not run. The
// recovery method under test is production code; only Docker I/O is a fixture.
func TestInterruptedPrerequisiteAliasRecovery(t *testing.T) {
	for _, tc := range []struct {
		name, fault string
		withBase    bool
	}{
		{name: "base-alias-already-absent"},
		{name: "both-aliases-retained", withBase: true},
		{name: "unknown-dispatch", fault: "unknown"},
		{name: "wrong-engine", fault: "engine"},
		{name: "wrong-alias-image", fault: "identity"},
		{name: "inspection-unavailable", fault: "inspect"},
		{name: "removal-unavailable", fault: "remove"},
		{name: "invalid-attempt", fault: "attempt"},
		{name: "published-candidate", fault: "published"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			binary := filepath.Join(dir, "docker")
			base := "sha256:" + strings.Repeat("b", 64)
			if tc.withBase {
				if err := os.WriteFile(filepath.Join(dir, "base-present"), nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			prerequisite := filepath.Join(dir, "prerequisite-present")
			if err := os.WriteFile(prerequisite, nil, 0600); err != nil {
				t.Fatal(err)
			}
			script := `#!/bin/sh
set -eu
state=$(dirname "$0")
for arg in "$@"; do last="$arg"; done
printf '%s\n' "$*" >> "$state/calls"
if [ "$1" = info ]; then echo '{"ID":"test-engine","OSType":"linux","Architecture":"amd64"}'; exit 0; fi
case "$1 $2" in
  'image inspect')
    case "$last" in
      ` + base + `) echo '{"io.pandbox.dependencies.base":"sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc","io.pandbox.runtime.protocol":"current","io.pandbox.runtime.contract":"current"}'; exit 0;;
      sha256:cccc*) echo '{"Id":"sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc","Os":"linux","Architecture":"amd64"}'; exit 0;;
      pandbox-build-base:*)
        if [ -e "$state/base-present" ]; then printf '%s\n' '` + base + `'; exit 0; fi;;
      pandbox-build-prerequisite:*)
        if [ -e "$state/prerequisite-present" ]; then printf '%s\n' 'sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc'; exit 0; fi;;
    esac
    printf 'No such image\n' >&2; exit 1;;
  'image rm')
    case "$last" in
      pandbox-build-base:*) rm -f "$state/base-present"; exit 0;;
      pandbox-build-prerequisite:*) rm -f "$state/prerequisite-present"; exit 0;;
    esac;;
esac
exit 99
`
			switch tc.fault {
			case "inspect":
				script = strings.Replace(script, "if [ -e \"$state/prerequisite-present\" ]; then", "echo unavailable >&2; exit 1; if [ -e \"$state/prerequisite-present\" ]; then", 1)
			case "remove":
				script = strings.Replace(script, "rm -f \"$state/prerequisite-present\"", "exit 1", 1)
			case "identity":
				script = strings.Replace(script, "then printf '%s\\n' 'sha256:cccc", "then printf '%s\\n' 'sha256:ffff", 1)
			}
			if err := os.WriteFile(binary, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			a := Artifact{Status: ArtifactFailed, BaseImage: base, Platform: "linux/amd64", Attempt: &MaterializationAttempt{
				EngineID: "test-engine", ID: strings.Repeat("a", 64), Locator: "pandbox-artifact:" + strings.Repeat("a", 64), Dispatched: true, Finished: true,
			}}
			switch tc.fault {
			case "unknown":
				a.Attempt.Finished = false
			case "engine":
				a.Attempt.EngineID = "other"
			case "attempt":
				a.Attempt.ID = "short"
			case "published":
				a.Status = ArtifactReady
			}
			cleanupErr := (BuildxBuilder{DockerBinary: binary}).cleanupUnpublishedAttempt(t.Context(), a)
			if tc.fault != "" {
				if cleanupErr == nil {
					t.Fatal("uncertain or unrelated cleanup reported success")
				}
				if _, err := os.Stat(prerequisite); err != nil {
					t.Fatal("unconfirmed alias was removed")
				}
				return
			}
			if cleanupErr != nil {
				t.Fatal(cleanupErr)
			}
			if err := (BuildxBuilder{DockerBinary: binary}).cleanupUnpublishedAttempt(t.Context(), a); err != nil {
				t.Fatalf("repeated cleanup: %v", err)
			}
			calls, _ := os.ReadFile(filepath.Join(dir, "calls"))
			if _, err := os.Stat(prerequisite); err == nil {
				t.Fatalf("recovery returned success but retained the prerequisite alias; calls:\n%s", calls)
			}
		})
	}
}

func TestPublishedImageAbsenceRequiresExactReadbacks(t *testing.T) {
	local := localTestImage("sha256:" + strings.Repeat("a", 64))
	attemptID := strings.Repeat("1", 64)
	attempt := &MaterializationAttempt{ID: attemptID, Locator: "pandbox-artifact:" + attemptID,
		EngineID: local.EngineID, Candidate: &local}
	for _, tc := range []struct {
		name, lookup, aliases, engine string
		missing                       bool
	}{
		{name: "exact ID and locator absent", missing: true},
		{name: "unrelated not found", lookup: "socket not found"},
		{name: "another image reported missing", lookup: "Error: No such image: sha256:" + strings.Repeat("b", 64)},
		{name: "not found inside transport output", lookup: "transport unavailable\nError: No such image: " + local.ImageID},
		{name: "exact ID with interrupted exit", lookup: "interrupted"},
		{name: "owned locator still names the image", aliases: "present"},
		{name: "locator read is unknown", aliases: "unknown"},
		{name: "Engine mismatch", engine: "wrong"},
		{name: "Engine platform mismatch", engine: "platform"},
		{name: "Engine changes across the negative lookup", engine: "swap"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			binary := filepath.Join(dir, "docker")
			t.Setenv("FROZEN_IMAGE", local.ImageID)
			t.Setenv("FROZEN_LOOKUP", tc.lookup)
			t.Setenv("FROZEN_ALIASES", tc.aliases)
			t.Setenv("FROZEN_ENGINE", tc.engine)
			sh := `#!/bin/sh
if [ "$1" = info ]; then
  engine=test-engine
  arch=x86_64
  case "$FROZEN_ENGINE" in
    wrong) engine=wrong-engine;;
    platform) arch=aarch64;;
    swap) if [ -f "$0.seen" ]; then engine=wrong-engine; else touch "$0.seen"; fi;;
  esac
  printf '{"ID":"%s","OSType":"linux","Architecture":"%s","NCPU":1}\n' "$engine" "$arch"
  exit 0
fi
if [ "$1 $2" != "image inspect" ]; then exit 91; fi
if [ "$5" = "$FROZEN_IMAGE" ]; then
  case "$FROZEN_LOOKUP" in
    interrupted) printf 'Error: No such image: %s\n' "$5" >&2; exit 124;;
    "") printf 'Error response from daemon: No such image: %s\n' "$5" >&2;;
    *) printf '%s\n' "$FROZEN_LOOKUP" >&2;;
  esac
  exit 1
fi
case "$FROZEN_ALIASES" in
  present) printf '{"Id":"%s","Os":"linux","Architecture":"amd64"}\n' "$FROZEN_IMAGE"; exit 0;;
  unknown) printf 'transport not found\n' >&2;;
  *) printf 'Error: No such image: %s\n' "$5" >&2;;
esac
exit 1
`
			if err := os.WriteFile(binary, []byte(sh), 0700); err != nil {
				t.Fatal(err)
			}
			b := BuildxBuilder{DockerBinary: binary, EngineID: local.EngineID}
			a := Artifact{Status: ArtifactReady, Image: local.ImageID, Platform: local.Platform, LocalImage: local, Attempt: attempt}
			if err := b.VerifyArtifact(t.Context(), a); err == nil || artifactImageMissing(err) != tc.missing {
				t.Fatalf("missing=%t, want %t, error=%v", artifactImageMissing(err), tc.missing, err)
			}
		})
	}
}
