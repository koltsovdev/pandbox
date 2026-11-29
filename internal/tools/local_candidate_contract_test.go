package tools

import (
	"encoding/json"
	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/koltsovdev/pandbox/internal/environment"
	"strings"
	"testing"
)

func TestPublicationEvidenceMustMatchDurableLocalCandidate(t *testing.T) {
	local := artifact.LocalImage{EngineID: "engine", ImageID: "sha256:" + strings.Repeat("a", 64), Platform: "linux/amd64"}
	resolution := environment.Resolution{Platform: local.Platform, BuildContract: "test-contract", EnvironmentFingerprint: "fingerprint"}
	a := Artifact{Kind: ArtifactWorkspaceEnvironment, BuildKey: strings.Repeat("b", 64), Platform: local.Platform, Environment: &resolution, Attempt: &MaterializationAttempt{EngineID: local.EngineID, Candidate: &local}}
	proof := ArtifactEvidence{SchemaVersion: CapabilityEvidenceVersion, Kind: a.Kind, Workspace: testWorkspaceVerification(a, local.ImageID), LocalImage: local, Image: local.ImageID, BuildKey: a.BuildKey, Platform: local.Platform, BuildContract: resolution.BuildContract, EnvironmentFingerprint: resolution.EnvironmentFingerprint}
	raw, _ := json.Marshal(proof)
	if err := validateBuildResult(a, local.ImageID, string(raw)); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		mutate func(*Artifact, *ArtifactEvidence)
	}{
		{"missing workspace verification", func(a *Artifact, p *ArtifactEvidence) { p.Workspace = nil }},
		{"failed public command", func(a *Artifact, p *ArtifactEvidence) {
			copy := *p.Workspace
			copy.Checks = append([]WorkspaceCheck(nil), p.Workspace.Checks...)
			copy.Checks[0].Status = "failed"
			p.Workspace = &copy
		}},
		{"foreign evidence Engine", func(a *Artifact, p *ArtifactEvidence) { p.LocalImage.EngineID = "foreign" }},
		{"replaced candidate", func(a *Artifact, p *ArtifactEvidence) {
			p.LocalImage.ImageID = "sha256:" + strings.Repeat("c", 64)
			p.Image = p.LocalImage.ImageID
		}},
		{"candidate not yet recorded", func(a *Artifact, p *ArtifactEvidence) { a.Attempt.Candidate = nil }},
	} {
		t.Run(test.name, func(t *testing.T) {
			candidate := a
			attempt := *a.Attempt
			candidate.Attempt = &attempt
			other := proof
			test.mutate(&candidate, &other)
			raw, _ := json.Marshal(other)
			if err := validateBuildResult(candidate, other.Image, string(raw)); err == nil {
				t.Fatal("substituted materialization was accepted")
			}
		})
	}
}
