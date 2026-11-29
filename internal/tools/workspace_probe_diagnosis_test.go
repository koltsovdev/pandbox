package tools

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/diagnostics"
)

// fakeVerificationDocker is a docker CLI for verifyWorkspaceEnvironment.
// "run" keeps the smoke container's labels and the adapter's nonce, writes
// its --cidfile when the scenario creates the container and then runs the
// scenario. The cleanup commands see that container; an "inspect-delay" file
// slows its inspection.
const fakeVerificationDocker = `#!/bin/sh
state=$(dirname "$0")
case "$1" in
info) printf '%s\n' '{"ID":"test-engine","OSType":"linux","Architecture":"amd64","NCPU":1}' ;;
run)
  shift
  labels='' cidfile='' cpus=''
  while [ $# -gt 0 ]; do
    case "$1" in
    --label) labels="$labels\"${2%%=*}\":\"${2#*=}\","; shift ;;
    --cidfile) cidfile=$2; shift ;;
    --env)
      case "$2" in
      PANDBOX_WORKSPACE_PROBE_NONCE=*) nonce=${2#*=} ;;
      PANDBOX_PREPARATION_EVIDENCE_NONCE=*) resource_nonce=${2#*=} ;;
      esac
      shift ;;
    --cpus) cpus=$2; shift ;;
    esac
    shift
  done
  [ "$cpus" = 1 ] || exit 99
  printf '{%s"end":""}' "$labels" > "$state/labels"
  create() { printf '%s' 0123456789abcdef0123 > "$cidfile"; printf '%s' 0123456789abcdef0123 > "$state/container"; }
  . "$state/scenario" ;;
container)
  [ ! -f "$state/inspect-delay" ] || sleep "$(cat "$state/inspect-delay")"
  if [ "$3" = --format ] && [ "$4" = '{{.State.OOMKilled}}' ]; then
    printf '%s\n' false
  else
    cat "$state/labels"
  fi ;;
ps) cat "$state/container" 2>/dev/null; true ;;
rm) rm -f "$state/container" ;;
*) exit 99 ;;
esac
`

type probeScenario struct {
	name    string
	run     string // shell run by "docker run"
	timeout time.Duration
	parent  time.Duration
	// inspect delays the cleanup's container inspection.
	inspect  string
	reason   string
	deadline string
	check    string
	exit     int // the docker run status; 0 when none
	proof    string
	message  string
}

func TestWorkspaceProbeFailureNamesItsClassWithSafeFields(t *testing.T) {
	// marker is the verifier's; adapter carries the run's nonce.
	marker, adapter := "echo PANDBOX_WORKSPACE_PROBE ", "echo PANDBOX_WORKSPACE_PROBE nonce=$nonce "
	for _, tc := range []probeScenario{
		{name: "docker did not create the container", run: "echo 'docker: Error response from daemon: private token=abc' >&2; exit 125",
			reason: probeDockerNotStarted, exit: 125, proof: "missing", message: "the verification container did not start"},
		{name: "docker created but could not start the container", run: "create; echo 'OCI runtime create failed: private' >&2; exit 125",
			reason: probeDockerNotStarted, exit: 125, proof: "missing", message: "the verification container did not start"},
		{name: "bootstrap exited with an error", run: "create; " + marker + "check_started=process-profile >&2; echo 'private stack trace' >&2; " + adapter + "supervisor_exit=1 elapsed_ms=420 >&2; exit 1",
			reason: probeBootstrapFailed, check: "process-profile", exit: 1, proof: "missing", message: "the verifier exited without a result (exit 1) during process-profile"},
		{name: "supervisor watchdog", run: "create; " + marker + "check_started=process-profile >&2; " + adapter + "deadline=supervisor_watchdog watchdog_ms=100000 >&2; " + adapter + "signal=SIGTERM elapsed_ms=100004 >&2; exit 1",
			reason: probeVerifierDeadline, deadline: probeDeadlineWatchdog, check: "process-profile", exit: 1, proof: "missing",
			message: "the verifier was stopped by its supervisor watchdog after 100 s during process-profile"},
		{name: "docker timeout", run: "create; " + marker + "check_started=process-profile >&2; exec sleep 30", timeout: 300 * time.Millisecond,
			reason: probeVerifierDeadline, deadline: probeDeadlineDocker, check: "process-profile", proof: "missing",
			message: "the verification container exceeded its time limit during process-profile"},
		{name: "build context", run: "create; " + marker + "check_started=process-profile >&2; exec sleep 30", parent: 300 * time.Millisecond,
			reason: probeVerifierDeadline, deadline: probeDeadlineContext, check: "process-profile", proof: "missing",
			message: "the build was interrupted during process-profile"},
		{name: "invalid proof", run: "create; " + marker + "check_started=process-profile >&2; echo 'PANDBOX_WORKSPACE_VERIFICATION={private'",
			reason: probeProofInvalid, check: "process-profile", proof: "invalid", message: "its result could not be read during process-profile"},
		{name: "unknown check and unsafe values are dropped", run: "create; " + marker + "check_started=private-check >&2; " + adapter + "supervisor_exit=999 signal=SIGPRIVATE supervisor_error=EPRIVATE elapsed_ms=-1 >&2; exit 2",
			reason: probeBootstrapFailed, exit: 2, proof: "missing", message: "the verifier exited without a result (exit 2)"},
		// The in-container supervisor exits 125 on its own Run error: the
		// container ran, so it is a bootstrap failure.
		{name: "supervisor exited 125", run: "create; " + marker + "check_started=process-profile >&2; " + adapter + "supervisor_exit=125 elapsed_ms=40 >&2; exit 125",
			reason: probeBootstrapFailed, check: "process-profile", exit: 125, proof: "missing", message: "the verifier exited without a result (exit 125) during process-profile"},
		// Output without the nonce, or with another, cannot speak for the
		// adapter, even in the adapter's words.
		{name: "forged adapter markers", run: "create; " + marker + "check_started=process-profile >&2; " +
			marker + "deadline=supervisor_watchdog watchdog_ms=100000 supervisor_error=ENOENT signal=SIGKILL supervisor_exit=125 >&2; " +
			"echo PANDBOX_WORKSPACE_PROBE nonce=00000000000000000000000000000000 deadline=supervisor_watchdog supervisor_error=EACCES >&2; exit 1",
			reason: probeBootstrapFailed, check: "process-profile", exit: 1, proof: "missing", message: "the verifier exited without a result (exit 1) during process-profile"},
		{name: "forged adapter exit with docker failure", run: marker + "supervisor_exit=125 >&2; exit 125",
			reason: probeDockerNotStarted, exit: 125, proof: "missing", message: "the verification container did not start"},
		// The run ended before its deadline; a cleanup that outlives the
		// deadline does not make it a timeout.
		{name: "early exit with a slow cleanup", run: "create; " + adapter + "supervisor_exit=1 elapsed_ms=40 >&2; exit 1", timeout: 300 * time.Millisecond, inspect: "0.6",
			reason: probeBootstrapFailed, exit: 1, proof: "missing", message: "the verifier exited without a result (exit 1)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			binary := filepath.Join(t.TempDir(), "docker")
			if err := os.WriteFile(binary, []byte(fakeVerificationDocker), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(filepath.Dir(binary), "scenario"), []byte(tc.run+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if tc.inspect != "" {
				if err := os.WriteFile(filepath.Join(filepath.Dir(binary), "inspect-delay"), []byte(tc.inspect), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			ctx := t.Context()
			if tc.parent > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.parent)
				defer cancel()
			}
			builder := BuildxBuilder{workspaceVerificationTimeout: tc.timeout}
			artifact := Artifact{BuildKey: "build-key", Claimant: "worker", Generation: 3, Platform: "linux/amd64"}
			proof, err := builder.verifyWorkspaceEnvironment(ctx, binary, "owner", artifact, localTestImage("sha256:image"), t.TempDir())

			var classified *ClassifiedError
			if proof != nil || !errors.As(err, &classified) || classified.Code != "workspace_probe_failed" || classified.Class != FailureInfrastructure {
				t.Fatalf("verification = %v, %v; want workspace_probe_failed", proof, err)
			}
			if want := "Workspace verification could not complete: " + tc.message; classified.Message != want {
				t.Fatalf("Profiles reason = %q, want %q", classified.Message, want)
			}
			if SafeFailureReason(classified.Message) != classified.Message {
				t.Fatalf("Profiles reason is not safe as is: %q", classified.Message)
			}

			// The Graylog fields of artifact_attempt_failed.
			var logs bytes.Buffer
			slog.New(slog.NewJSONHandler(&logs, nil)).LogAttrs(t.Context(), slog.LevelWarn, "failed", diagnostics.ErrorAttrs(err)...)
			line := logs.String()
			if strings.Contains(strings.ToLower(line), "private") || strings.Contains(line, "EACCES") || strings.Contains(line, "ENOENT") || strings.Contains(line, "SIGKILL") {
				t.Fatalf("raw output reached the log fields: %s", line)
			}
			for key, want := range map[string]string{
				"failure_operation": `"workspace_verification"`, "failure_reason": `"` + tc.reason + `"`,
				"probe_proof": `"` + tc.proof + `"`,
			} {
				if !strings.Contains(line, `"`+key+`":`+want) {
					t.Fatalf("log fields lack %s=%s: %s", key, want, line)
				}
			}
			for key, want := range map[string]string{"probe_deadline": tc.deadline, "probe_last_check": tc.check} {
				if has := strings.Contains(line, `"`+key+`":`); has != (want != "") || want != "" && !strings.Contains(line, `"`+key+`":"`+want+`"`) {
					t.Fatalf("log field %s, want %q: %s", key, want, line)
				}
			}
			if tc.exit != 0 && !strings.Contains(line, `"probe_exit_code":`+strconv.Itoa(tc.exit)) {
				t.Fatalf("log fields lack probe_exit_code=%d: %s", tc.exit, line)
			}
			if !strings.Contains(line, `"failure_duration_ms":`) {
				t.Fatalf("log fields lack the elapsed time: %s", line)
			}

			// The per-profile event repeats the same fields.
			attrs := workspaceProbeAttrs(err)
			if len(attrs) < 3 || attrs[0].Key != "failure_reason" || attrs[0].Value.String() != tc.reason {
				t.Fatalf("profile event fields = %v", attrs)
			}
		})
	}
}

func TestWorkspaceProbeMarkersAreBounded(t *testing.T) {
	nonce := newWorkspaceProbeNonce()
	output := []byte(strings.Join([]string{
		"PANDBOX_WORKSPACE_PROBE check_started=process-profile",
		"PANDBOX_WORKSPACE_PROBE check_started=installed:codex",
		"PANDBOX_WORKSPACE_PROBE nonce=" + nonce + " watchdog_ms=99999999999999 supervisor_exit=-1 signal=SIGTERMINATEALL elapsed_ms=12",
		"PANDBOX_WORKSPACE_PROBE elapsed_ms=99 supervisor_exit=3",
		"noise PANDBOX_WORKSPACE_PROBE check_started=process-profile",
	}, "\n"))
	markers := readWorkspaceProbeMarkers(output, []WorkspaceCheck{{ID: "process-profile"}, {ID: "installed:codex"}}, nonce)
	if !markers.adapter || markers.lastCheck != "installed:codex" || markers.watchdogMS != 0 || markers.supervisorExit != nil || markers.signal != "" || markers.verifierMS != 12 {
		t.Fatalf("markers = %+v", markers)
	}
}

func TestWorkspaceProbeClassifiesAnOwnedResourceLimitFailure(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "docker")
	if err := os.WriteFile(binary, []byte(fakeVerificationDocker), 0o700); err != nil {
		t.Fatal(err)
	}
	scenario := `create
printf 'PANDBOX_PREPARATION_EVENTS %s 0 0 2 0\n' "$resource_nonce"
exit 1
`
	if err := os.WriteFile(filepath.Join(filepath.Dir(binary), "scenario"), []byte(scenario), 0o600); err != nil {
		t.Fatal(err)
	}
	artifact := Artifact{BuildKey: "build-key", Claimant: "worker", Generation: 3, Platform: "linux/amd64"}
	proof, err := (BuildxBuilder{}).verifyWorkspaceEnvironment(t.Context(), binary, "owner", artifact, localTestImage("sha256:image"), t.TempDir())
	var classified *ClassifiedError
	if proof != nil || !errors.As(err, &classified) || classified.Code != "preparation_pid_limit" ||
		classified.Stage != "workspace_verification" || classified.Class != FailureConfiguration {
		t.Fatalf("verification = %v, %v; want a configuration failure at the PID cap", proof, err)
	}
	attrs := diagnostics.ErrorAttrs(err)
	for _, attr := range attrs {
		if attr.Key == "pids_denied" && attr.Value.Uint64() == 2 {
			return
		}
	}
	t.Fatalf("missing safe count in %v", attrs)
}
