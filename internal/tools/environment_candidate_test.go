package tools

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/environment"
)

// candidateWorkerStore models the publication CAS of the profile store:
// publishing a pending definition promotes it and advances the revision.
type candidateWorkerStore struct {
	profileWorkerStore
	publications int
}

func (s *candidateWorkerStore) CompleteEnvironmentResolutionCAS(_ context.Context, id string, revision int64, fingerprint string, resolution environment.Resolution, _ time.Time) (bool, error) {
	p := &s.profile
	if id != p.ID || revision != p.Revision || p.Desired == nil || p.Desired.EnvironmentFingerprint != fingerprint {
		return false, nil
	}
	p.Ready, p.Status, p.Failure = &resolution, "ready", ""
	if p.Work != nil && resolution.PreparationTarget != "" {
		p.Work.Phase = "idle"
	}
	p.PublishedDefinition = p.TargetDefinition().PublicationDefinition()
	if p.PendingDefinition != nil {
		p.Definition, p.PendingDefinition = *p.PendingDefinition, nil
		p.Revision++
	}
	s.publications++
	return true, nil
}

func (s *candidateWorkerStore) confirmProbe(ctx context.Context, req environment.ProbeRequest) (environment.ProbeResult, error) {
	a, err := s.Artifact(ctx, req.Artifact.BuildKey)
	if err != nil {
		return environment.ProbeResult{}, err
	}
	binding, err := BindEnvironmentProbe(req, *s.profile.Desired, a)
	if err != nil {
		return environment.ProbeResult{}, err
	}
	published, err := s.CompleteEnvironmentResolutionCAS(ctx, req.ProfileID, req.Revision, req.Fingerprint, binding, time.Now())
	return environment.ProbeResult{Published: published, Stale: !published}, err
}

func readyWorkspaceArtifact(t *testing.T, a Artifact) Artifact {
	t.Helper()
	a.Image = "sha256:" + strings.Repeat("c", 64)
	a.LocalImage = localTestImage(a.Image)
	a.Status = ArtifactReady
	evidence := ArtifactEvidence{SchemaVersion: CapabilityEvidenceVersion, Kind: ArtifactWorkspaceEnvironment, LocalImage: a.LocalImage, Image: a.Image, BuildKey: a.BuildKey, Platform: a.Platform, BaseImage: a.BaseImage, BuildInputDigest: a.BuildInputDigest, BuildContract: a.Environment.BuildContract, EnvironmentFingerprint: a.Environment.EnvironmentFingerprint, Workspace: testWorkspaceVerification(a, a.Image)}
	encoded, err := json.Marshal(evidence)
	if err != nil {
		t.Fatal(err)
	}
	a.Evidence = string(encoded)
	return a
}

func TestCandidateWithChangedComponentsButSameBuildIsPromoted(t *testing.T) {
	ctx := context.Background()
	queue := &profileArtifactQueue{artifacts: map[string]Artifact{}}
	worker := &Worker{repository: queue, config: WorkerConfig{Service: ServiceConfig{BaseImage: "sha256:base", Platform: "linux/amd64"}, Mise: fixedMiseInput{}, MaxQueued: 8}, now: time.Now}
	versions := map[string]ComponentCatalog{"tools:go": testComponentCatalog("core:go", "1.19.13", []MiseVersion{{Version: "1.19.13"}}, time.Now())}
	exact := environment.Definition{Tools: []environment.ToolChoice{{ID: "go", Selector: environment.Selector{Kind: environment.SelectExact, Version: "1.19.13"}}}, Services: []environment.ServiceChoice{}}
	store := &candidateWorkerStore{profileWorkerStore: profileWorkerStore{profile: environment.Profile{ID: "candidate", Revision: 1, Definition: exact, Status: "preparing"}, queue: queue}}
	worker.config.EnvironmentProbe = store.confirmProbe
	if err := worker.reconcileEnvironmentProfile(ctx, store, store.profile, versions); err != nil || store.profile.Desired == nil {
		t.Fatalf("first resolve: %+v %v", store.profile, err)
	}
	key := store.profile.Desired.WorkspaceBuildKey
	queue.artifacts[key] = readyWorkspaceArtifact(t, queue.artifacts[key])
	if err := worker.reconcileEnvironmentProfile(ctx, store, store.profile, versions); err != nil || store.publications != 1 || !store.profile.ReadyForCreate(time.Now()) {
		t.Fatalf("first publication: %+v %v", store.profile, err)
	}
	live := *store.profile.Ready

	// The owner switches Exact to Latest. Latest resolves to the same version,
	// so the candidate's build equals the live release; the components differ.
	latest := environment.Definition{Tools: []environment.ToolChoice{{ID: "go", Selector: environment.Selector{Kind: environment.SelectLatest}}}, Services: []environment.ServiceChoice{}}
	store.profile.PendingDefinition = &latest
	store.profile.Revision, store.profile.Status, store.profile.Desired = 2, "preparing", nil
	if !store.profile.ReadyForCreate(time.Now()) {
		t.Fatal("pending candidate revoked the live release")
	}
	if err := worker.reconcileEnvironmentProfile(ctx, store, store.profile, versions); err != nil {
		t.Fatal(err)
	}
	p := store.profile
	if store.publications != 2 || p.PendingDefinition != nil || p.Revision != 3 || p.Definition.Tools[0].Selector.Kind != environment.SelectLatest || p.Ready.WorkspaceBuildKey != live.WorkspaceBuildKey || p.PublishedDefinition != latest.PublicationDefinition() {
		t.Fatalf("same-build candidate was not promoted: publications=%d %+v", store.publications, p)
	}
	// After promotion an unchanged profile is not published again.
	if err := worker.reconcileEnvironmentProfile(ctx, store, store.profile, versions); err != nil || store.publications != 2 || store.profile.Revision != 3 {
		t.Fatalf("promoted profile republished: publications=%d %+v %v", store.publications, store.profile, err)
	}
}

func TestFailedCandidateKeepsLiveDefinitionAndRelease(t *testing.T) {
	ctx := context.Background()
	queue := &profileArtifactQueue{artifacts: map[string]Artifact{}}
	worker := &Worker{repository: queue, config: WorkerConfig{Service: ServiceConfig{BaseImage: "sha256:base", Platform: "linux/amd64"}, Mise: fixedMiseInput{}, MaxQueued: 8}, now: time.Now}
	versions := map[string]ComponentCatalog{"tools:go": testComponentCatalog("core:go", "1.20.0", []MiseVersion{{Version: "1.20.0"}, {Version: "1.19.13"}}, time.Now())}
	live := environment.Definition{Tools: []environment.ToolChoice{{ID: "go", Selector: environment.Selector{Kind: environment.SelectExact, Version: "1.19.13"}}}, Services: []environment.ServiceChoice{}}
	store := &candidateWorkerStore{profileWorkerStore: profileWorkerStore{profile: environment.Profile{ID: "failing", Revision: 1, Definition: live, Status: "preparing"}, queue: queue}}
	worker.config.EnvironmentProbe = store.confirmProbe
	if err := worker.reconcileEnvironmentProfile(ctx, store, store.profile, versions); err != nil {
		t.Fatal(err)
	}
	key := store.profile.Desired.WorkspaceBuildKey
	queue.artifacts[key] = readyWorkspaceArtifact(t, queue.artifacts[key])
	if err := worker.reconcileEnvironmentProfile(ctx, store, store.profile, versions); err != nil || store.publications != 1 {
		t.Fatalf("live publication: %+v %v", store.profile, err)
	}
	release := store.profile.Ready.ReleaseID()

	// The candidate selects a version that cannot be frozen for this platform.
	broken := environment.Definition{Tools: []environment.ToolChoice{{ID: "go", Selector: environment.Selector{Kind: environment.SelectExact, Version: "1.20.0"}}}, Services: []environment.ServiceChoice{}}
	store.profile.PendingDefinition = &broken
	store.profile.Revision, store.profile.Status, store.profile.Desired = 2, "preparing", nil
	worker.config.Mise = failingMiseInput{err: &MiseCommandError{Stage: "lock", Backend: "core:go", Kind: miseFailureUnsupported, Version: "1.20.0", TargetPlatform: "linux/amd64"}}
	if err := worker.reconcileEnvironmentProfile(ctx, store, store.profile, versions); err == nil {
		t.Fatal("candidate freeze failure was not reported")
	}
	p := store.profile
	if p.Status != "failed" || p.PendingDefinition == nil || p.Definition.Tools[0].Selector.Version != "1.19.13" || store.publications != 1 {
		t.Fatalf("failed candidate replaced the live definition: %+v", p)
	}
	decision := p.DecideAdmission(time.Now())
	public := p.PublicAt(time.Now())
	if decision.State != environment.AdmissionAdmitted || decision.ReleaseID != release || public.Candidate == nil || public.Candidate.State != "failed" || public.Candidate.Reason == "" || public.Definition.Tools[0].Selector.Version != "1.19.13" {
		t.Fatalf("failed candidate did not keep serving the live release: decision=%+v candidate=%+v", decision, public.Candidate)
	}
}
