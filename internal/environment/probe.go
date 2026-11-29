package environment

import (
	"strings"

	"github.com/koltsovdev/pandbox/internal/artifact"
)

const (
	StageSandboxConfirmation = "sandbox_confirmation"
	ProbeBusyCode            = "sandbox_confirmation_busy"
	// SandboxConfirmationWorkStage preserves the stored stage used by releases
	// that prepared service images without creating a sandbox.
	SandboxConfirmationWorkStage = "service_images"
	probeTargetPrefix            = StageSandboxConfirmation + ":"
	probeContract                = "environment-probe-v1"
)

// ProbeRequest names immutable inputs and the current Worker claim. The
// Manager reconstructs the resolution from storage.
type ProbeRequest struct {
	ProfileID   string       `json:"profile_id"`
	OwnerID     string       `json:"owner_id"`
	Revision    int64        `json:"revision"`
	Fingerprint string       `json:"fingerprint"`
	Artifact    artifact.Ref `json:"artifact"`
	Claimant    string       `json:"claimant"`
	Fence       int64        `json:"fence"`
}

func (r ProbeRequest) Target() string {
	id, _ := hash(struct {
		Contract, Fingerprint string
		Artifact              artifact.Ref
	}{probeContract, r.Fingerprint, r.Artifact})
	return probeTargetPrefix + id
}

func (w PreparationWork) IsSandboxConfirmation() bool {
	return w.Stage == SandboxConfirmationWorkStage && strings.HasPrefix(w.Target, probeTargetPrefix)
}

type ProbeResult struct {
	SessionID string `json:"session_id,omitempty"`
	Published bool   `json:"published"`
	Stale     bool   `json:"stale"`
	Retryable bool   `json:"retryable"`
	Reason    string `json:"reason,omitempty"`
	Code      string `json:"code,omitempty"`
}
