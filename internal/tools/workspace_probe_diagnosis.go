package tools

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/koltsovdev/pandbox/internal/diagnostics"
	"golang.org/x/sys/unix"
)

// workspaceVerificationTimeout bounds the docker run of the workspace
// verifier. It outlives the adapter's supervisor watchdog
// (process-profile-exec.mjs) so that the watchdog reports first.
const workspaceVerificationTimeout = 210 * time.Second

// The verifier and its adapter print single marker lines with this prefix
// and key=value fields. Only the fields below are read, and each value is
// checked against a closed vocabulary or a numeric bound, so tool output
// never reaches a log.
const workspaceProbeMarker = "PANDBOX_WORKSPACE_PROBE "

// workspaceProbeNonceEnv carries a per-run nonce to the adapter, which runs
// as root. The verifier runs as another user with a replaced environment and
// cannot read it, so a marker with the nonce comes from the adapter.
const workspaceProbeNonceEnv = "PANDBOX_WORKSPACE_PROBE_NONCE"

// Workspace verification failures that end without a verification result.
// They share workspace_probe_failed because retries treat them alike;
// failure_reason names the class.
const (
	probeDockerNotStarted = "docker_not_started"
	probeBootstrapFailed  = "bootstrap_failed"
	probeVerifierDeadline = "verifier_deadline"
	probeProofInvalid     = "proof_invalid"
)

// Whose deadline stopped the verifier.
const (
	probeDeadlineWatchdog = "supervisor_watchdog"
	probeDeadlineDocker   = "docker_timeout"
	probeDeadlineContext  = "context"
)

// dockerRunFailed is the docker CLI's own failure status. The in-container
// supervisor can exit with it too, so it alone does not prove that the
// container did not run.
const dockerRunFailed = 125

// The signals and supervisor spawn errors a log field may name. They match
// the lists in process-profile-exec.mjs.
var (
	probeSignals = map[string]bool{
		"SIGABRT": true, "SIGBUS": true, "SIGFPE": true, "SIGHUP": true, "SIGILL": true, "SIGINT": true,
		"SIGKILL": true, "SIGPIPE": true, "SIGQUIT": true, "SIGSEGV": true, "SIGSYS": true, "SIGTERM": true,
		"SIGTRAP": true, "SIGUSR1": true, "SIGUSR2": true, "SIGXCPU": true, "SIGXFSZ": true,
	}
	probeSpawnErrors = map[string]bool{
		"E2BIG": true, "EACCES": true, "EAGAIN": true, "ECONNREFUSED": true, "ECONNRESET": true, "EMFILE": true,
		"ENFILE": true, "ENOENT": true, "ENOEXEC": true, "ENOMEM": true, "EPERM": true, "EPIPE": true,
		"ETXTBSY": true, "unclassified": true,
	}
)

func newWorkspaceProbeNonce() string {
	var value [16]byte
	_, _ = rand.Read(value[:])
	return hex.EncodeToString(value[:])
}

// workspaceRunOutcome is how the docker run ended, read as soon as it
// returned: the cleanup that follows may outlive a deadline that did not
// stop the run.
type workspaceRunOutcome struct {
	err, parent, verify error
	markers             workspaceProbeMarkers
}

func endWorkspaceRun(parent, verify context.Context, runErr error, output []byte, checks []WorkspaceCheck, nonce string) workspaceRunOutcome {
	return workspaceRunOutcome{err: runErr, parent: parent.Err(), verify: verify.Err(), markers: readWorkspaceProbeMarkers(output, checks, nonce)}
}

// dockerFailedItself: docker run answered with its own failure status, no
// deadline was involved and the adapter never reported, so the container
// did not run.
func (o workspaceRunOutcome) dockerFailedItself() bool {
	var exitError *exec.ExitError
	return o.parent == nil && o.verify == nil && !o.markers.adapter &&
		errors.As(o.err, &exitError) && exitError.ExitCode() == dockerRunFailed
}

type workspaceProbeDiagnosis struct {
	Reason   string
	Deadline string
	// LastCheck is the last check the verifier started, one of the
	// requested check IDs.
	LastCheck string
	// Proof is "missing", "invalid" or "present".
	Proof string
	// ExitCode is the docker run status; SupervisorExit and Signal are the
	// supervisor's as reported by the adapter.
	ExitCode       *int
	SupervisorExit *int
	Signal         string
	WatchdogMS     int64
	VerifierMS     int64
	SupervisorErr  string
}

type workspaceProbeMarkers struct {
	// adapter: at least one marker carried the run's nonce.
	adapter        bool
	lastCheck      string
	watchdog       bool
	watchdogMS     int64
	supervisorExit *int
	signal         string
	verifierMS     int64
	supervisorErr  string
}

// readWorkspaceProbeMarkers reads the verifier's check markers, limited to
// the requested check IDs, and the adapter's markers, only from lines that
// carry the run's nonce.
func readWorkspaceProbeMarkers(output []byte, checks []WorkspaceCheck, nonce string) workspaceProbeMarkers {
	requested := make(map[string]bool, len(checks))
	for _, check := range checks {
		requested[check.ID] = true
	}
	var markers workspaceProbeMarkers
	for _, line := range strings.Split(string(output), "\n") {
		text, ok := strings.CutPrefix(strings.TrimSpace(line), workspaceProbeMarker)
		if !ok {
			continue
		}
		fields := map[string]string{}
		for _, field := range strings.Fields(text) {
			key, value, _ := strings.Cut(field, "=")
			fields[key] = value
		}
		if requested[fields["check_started"]] {
			markers.lastCheck = fields["check_started"]
		}
		if nonce == "" || fields["nonce"] != nonce {
			continue
		}
		markers.adapter = true
		for key, value := range fields {
			switch key {
			case "deadline":
				markers.watchdog = markers.watchdog || value == probeDeadlineWatchdog
			case "watchdog_ms":
				markers.watchdogMS = boundedMilliseconds(value)
			case "supervisor_exit":
				if code, err := strconv.Atoi(value); err == nil && code >= 0 && code <= 255 {
					markers.supervisorExit = &code
				}
			case "signal":
				if probeSignals[value] {
					markers.signal = value
				}
			case "elapsed_ms":
				markers.verifierMS = boundedMilliseconds(value)
			case "supervisor_error":
				if probeSpawnErrors[value] {
					markers.supervisorErr = value
				}
			}
		}
	}
	return markers
}

func boundedMilliseconds(value string) int64 {
	milliseconds, err := strconv.ParseInt(value, 10, 64)
	if err != nil || milliseconds < 0 || milliseconds > int64(24*time.Hour/time.Millisecond) {
		return 0
	}
	return milliseconds
}

// diagnoseWorkspaceProbe names why a verifier run ended without a usable
// result.
func diagnoseWorkspaceProbe(run workspaceRunOutcome, proof string) workspaceProbeDiagnosis {
	markers := run.markers
	diagnosis := workspaceProbeDiagnosis{
		LastCheck: markers.lastCheck, Proof: proof, SupervisorExit: markers.supervisorExit, Signal: markers.signal,
		WatchdogMS: markers.watchdogMS, VerifierMS: markers.verifierMS, SupervisorErr: markers.supervisorErr,
	}
	var exitError *exec.ExitError
	started := errors.As(run.err, &exitError)
	if started {
		code := exitError.ExitCode()
		if status, ok := exitError.Sys().(syscall.WaitStatus); ok && status.Signaled() {
			code = -1
			if name := unix.SignalName(status.Signal()); diagnosis.Signal == "" && probeSignals[name] {
				diagnosis.Signal = name
			}
		}
		if code >= 0 {
			diagnosis.ExitCode = &code
		}
	}
	switch {
	case run.parent != nil:
		diagnosis.Reason, diagnosis.Deadline = probeVerifierDeadline, probeDeadlineContext
	case errors.Is(run.verify, context.DeadlineExceeded):
		diagnosis.Reason, diagnosis.Deadline = probeVerifierDeadline, probeDeadlineDocker
	case markers.watchdog:
		diagnosis.Reason, diagnosis.Deadline = probeVerifierDeadline, probeDeadlineWatchdog
	case run.err != nil && !started, run.dockerFailedItself():
		diagnosis.Reason = probeDockerNotStarted
	case proof == "invalid":
		diagnosis.Reason = probeProofInvalid
	default:
		diagnosis.Reason = probeBootstrapFailed
	}
	return diagnosis
}

// message is the Profiles reason: fixed text with safe identifiers only.
func (d workspaceProbeDiagnosis) message() string {
	const prefix = "Workspace verification could not complete: "
	var text string
	switch d.Reason {
	case probeDockerNotStarted:
		text = "the verification container did not start"
	case probeProofInvalid:
		text = "its result could not be read"
	case probeVerifierDeadline:
		switch d.Deadline {
		case probeDeadlineWatchdog:
			text = "the verifier was stopped by its supervisor watchdog"
			if d.WatchdogMS > 0 {
				text += fmt.Sprintf(" after %d s", d.WatchdogMS/1000)
			}
		case probeDeadlineDocker:
			text = "the verification container exceeded its time limit"
		default:
			text = "the build was interrupted"
		}
	default:
		text = "the verifier exited without a result"
		if d.SupervisorExit != nil {
			text += fmt.Sprintf(" (exit %d)", *d.SupervisorExit)
		} else if d.ExitCode != nil {
			text += fmt.Sprintf(" (exit %d)", *d.ExitCode)
		}
		if d.Signal != "" {
			text += " (" + d.Signal + ")"
		}
	}
	if d.LastCheck != "" {
		text += " during " + d.LastCheck
	}
	return prefix + text
}

func (d workspaceProbeDiagnosis) attrs() []slog.Attr {
	attrs := []slog.Attr{slog.String("probe_proof", d.Proof)}
	if d.Deadline != "" {
		attrs = append(attrs, slog.String("probe_deadline", d.Deadline))
	}
	if d.LastCheck != "" {
		attrs = append(attrs, slog.String("probe_last_check", d.LastCheck))
	}
	if d.ExitCode != nil {
		attrs = append(attrs, slog.Int("probe_exit_code", *d.ExitCode))
	}
	if d.SupervisorExit != nil {
		attrs = append(attrs, slog.Int("probe_supervisor_exit_code", *d.SupervisorExit))
	}
	if d.Signal != "" {
		attrs = append(attrs, slog.String("probe_signal", d.Signal))
	}
	if d.VerifierMS > 0 {
		attrs = append(attrs, slog.Int64("probe_verifier_elapsed_ms", d.VerifierMS))
	}
	if d.WatchdogMS > 0 {
		attrs = append(attrs, slog.Int64("probe_watchdog_ms", d.WatchdogMS))
	}
	if d.SupervisorErr != "" {
		attrs = append(attrs, slog.String("probe_supervisor_error", d.SupervisorErr))
	}
	return attrs
}

// workspaceProbeFailure keeps the run and context errors as causes and adds
// the diagnosis as safe operation fields.
func workspaceProbeFailure(d workspaceProbeDiagnosis, elapsed time.Duration, output []byte, run workspaceRunOutcome) *ClassifiedError {
	cause := errors.Join(run.err, run.verify)
	if cause == nil {
		cause = errors.New("workspace verification ended without a usable result")
	}
	return &ClassifiedError{
		Class: FailureInfrastructure, Code: "workspace_probe_failed", Stage: "workspace_verification",
		Message: d.message(), Details: boundedCommandOutput(output),
		Err: &diagnostics.OperationError{Operation: "workspace_verification", Reason: d.Reason, Duration: elapsed, Attrs: d.attrs(), Err: cause},
	}
}

// workspaceProbeAttrs repeats a verifier diagnosis on events that do not
// carry the error itself, such as the per-profile failure event.
func workspaceProbeAttrs(err error) []slog.Attr {
	var operation *diagnostics.OperationError
	if !errors.As(err, &operation) || operation.Operation != "workspace_verification" {
		return nil
	}
	attrs := []slog.Attr{slog.String("failure_reason", diagnostics.ID(operation.Reason)), slog.Duration("failure_duration_ms", operation.Duration)}
	return append(attrs, operation.Attrs...)
}
