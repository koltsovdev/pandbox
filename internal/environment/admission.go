package environment

import (
	"slices"
	"sort"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
)

const (
	AdmissionAdmitted = "admitted"
	AdmissionWaiting  = "waiting"
	AdmissionRejected = "rejected"
)

type Admission struct {
	State         string     `json:"state"`
	ReleaseID     string     `json:"release_id,omitempty"`
	ReasonCode    string     `json:"reason_code,omitempty"`
	PreparationID string     `json:"preparation_id,omitempty"`
	NextAttemptAt *time.Time `json:"next_attempt_at,omitempty"`
	MetadataFresh bool       `json:"metadata_fresh"`
}

// PublicationDefinition binds a release to component intent, not the display
// name or component order. A component edit is a pending candidate until its
// own release is published.
func (d Definition) PublicationDefinition() string {
	d.ComponentOrder = nil
	d.Tools = slices.Clone(d.Tools)
	d.Services = slices.Clone(d.Services)
	sort.Slice(d.Tools, func(i, j int) bool { return d.Tools[i].ID < d.Tools[j].ID })
	sort.Slice(d.Services, func(i, j int) bool { return d.Services[i].ID < d.Services[j].ID })
	id, _ := hash(d) // Definition contains only JSON-encodable data.
	return id
}

// ReleaseID excludes discovery timestamps: refreshing the same observation does
// not replace an immutable release. Image and capability evidence are included.
func (r Resolution) ReleaseID() string {
	id, _ := hash(struct {
		Fingerprint                   string
		Image                         artifact.LocalImage
		Capability, Adapter, Provider string
	}{r.EnvironmentFingerprint, r.LocalImage, r.CodexCapabilityEvidence, r.CodexAdapterContract, r.CodexMetadataProvider})
	return id
}

// DecideAdmission has one policy: a Sandbox starts from the last verified
// release (Ready) of the live profile definition, whatever its candidate is
// doing. A pending definition edit, a preparing or a failed candidate never
// revokes that release; only its absence (first build, changed build
// contract) makes a creation wait.
func (p Profile) DecideAdmission(now time.Time) Admission {
	result := Admission{State: AdmissionWaiting, ReasonCode: "environment_preparing"}
	if p.Preparation != nil {
		result.PreparationID = p.Preparation.Identity
		result.NextAttemptAt = p.Preparation.NextAttemptAt
	}
	if p.Status == "archived" || p.ArchivedAt != nil {
		result.State, result.ReasonCode = AdmissionRejected, "profile_archived"
		return result
	}
	result.MetadataFresh = p.Ready != nil && (!p.Definition.HasLatest() || now.UTC().Before(p.Ready.ValidUntil))
	if p.ReleaseEligible(now) {
		result.State, result.ReasonCode, result.ReleaseID = AdmissionAdmitted, "", p.Ready.ReleaseID()
		return result
	}
	if p.Status == "failed" || p.Preparation != nil && p.Preparation.State == "failed" {
		result.State, result.ReasonCode = AdmissionRejected, "environment_failed"
		if p.Preparation != nil && p.Preparation.ReasonCode != "" {
			result.ReasonCode = p.Preparation.ReasonCode
		}
	}
	return result
}

// ReleaseEligible reports whether Ready is a complete verified release of the
// current definition. Records published before publication binding existed
// remain usable only while they are also the current verified candidate.
func (p Profile) ReleaseEligible(now time.Time) bool {
	return p.publishedReleaseEligible() || p.PublishedDefinition == "" && p.CandidateReady(now)
}

func (p Profile) publishedReleaseEligible() bool {
	ready := p.Ready
	if ready == nil || ready.LocalImage.Validate() != nil || ready.WorkspaceImage != ready.LocalImage.ImageID || ready.Platform != ready.LocalImage.Platform || p.PublishedDefinition != p.Definition.PublicationDefinition() {
		return false
	}
	// A candidate resolved under another workspace build contract means the
	// running Manager no longer builds the contract of Ready: wait for the
	// rebuild instead of admitting it.
	if p.Desired != nil && p.Desired.BuildContract != ready.BuildContract {
		return false
	}
	key, fingerprint, err := ready.Identity()
	return err == nil && key == ready.WorkspaceBuildKey && fingerprint == ready.EnvironmentFingerprint
}

// CandidateReady describes completed preparation of the target definition with
// fresh metadata. A pending definition is complete only once it is promoted.
// Admission does not require it; projection reports it.
func (p Profile) CandidateReady(now time.Time) bool {
	r := p.Ready
	return p.PendingDefinition == nil && p.Status == "ready" && p.Desired != nil && r != nil && r.LocalImage.Validate() == nil && r.WorkspaceImage == r.LocalImage.ImageID && r.Platform == r.LocalImage.Platform && p.Desired.EnvironmentFingerprint == r.EnvironmentFingerprint && (!p.Definition.HasLatest() || now.UTC().Before(r.ValidUntil) && now.UTC().Before(p.Desired.ValidUntil))
}
