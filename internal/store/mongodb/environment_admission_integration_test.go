//go:build integration

package mongodb

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/tools"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestPublishedEnvironmentSurvivesDiscoveryFailureAndStaleFailureCAS(t *testing.T) {
	s, ctx, _ := catalogIntegrationStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	p := environment.Profile{ID: "release-profile", OwnerID: "owner", Name: "Release", Revision: 1, Definition: environment.Definition{Tools: []environment.ToolChoice{{ID: "codex", Selector: environment.Selector{Kind: environment.SelectLatest}}}, Services: []environment.ServiceChoice{}}, CreatedAt: now, UpdatedAt: now}
	if err := s.CreateEnvironmentProfile(ctx, p); err != nil {
		t.Fatal(err)
	}
	r := environment.Resolution{ResolvedAt: now, ValidUntil: now.Add(time.Hour), Platform: "linux/amd64", BuildContract: tools.WorkspaceBuildContract(), BaseImage: "base", BuildInputDigest: strings.Repeat("a", 64), Tools: []environment.Tool{{ID: "codex", Version: "1"}}, Services: []environment.Service{}, WorkspaceImage: "sha256:" + strings.Repeat("a", 64)}
	r.LocalImage = localTestImage(r.WorkspaceImage)
	r.WorkspaceBuildKey, r.EnvironmentFingerprint, _ = r.Identity()
	if ok, err := s.SetEnvironmentDesiredCAS(ctx, p.ID, 1, r, now); err != nil || !ok {
		t.Fatalf("desired %v %v", ok, err)
	}
	before, err := s.EnvironmentProfile(ctx, p.OwnerID, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := s.CompleteEnvironmentResolutionCAS(ctx, p.ID, 1, r.EnvironmentFingerprint, r, now); err != nil || !ok {
		t.Fatalf("publish %v %v", ok, err)
	}
	// Same millisecond and unchanged fingerprint: epoch must still fence old failure.
	if ok, err := s.FailEnvironmentResolutionCAS(ctx, before, "old failure", now); err != nil || ok {
		t.Fatalf("stale failure applied %v %v", ok, err)
	}
	current, err := s.EnvironmentProfile(ctx, p.OwnerID, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	later := now.Add(2 * time.Hour)
	if ok, err := s.FailEnvironmentResolutionCAS(ctx, current, "discovery unavailable", later); err != nil || !ok {
		t.Fatalf("failure %v %v", ok, err)
	}
	current, err = s.EnvironmentProfile(ctx, p.OwnerID, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	if current.Ready == nil || current.Ready.ReleaseID() != r.ReleaseID() || !current.ReadyForCreate(later) || current.Status != "failed" {
		t.Fatalf("lost publication: %+v", current)
	}
	if ok, err := s.FailEnvironmentResolutionCAS(ctx, current, current.Failure, later.Add(time.Minute)); err != nil || ok {
		t.Fatalf("repeated failure moved the Retry timestamp: %t %v", ok, err)
	}
	repeated, err := s.EnvironmentProfile(ctx, p.OwnerID, p.ID)
	if err != nil || !repeated.UpdatedAt.Equal(later) {
		t.Fatalf("repeated failure changed updated_at: %v %v", repeated.UpdatedAt, err)
	}
	// An image record must exist and remain ready; historical ready alone is insufficient.
	admitted, err := s.EnvironmentProfileForAdmission(ctx, p.OwnerID, p.ID)
	if err != nil || admitted.ReadyForCreate(later) {
		t.Fatalf("absent artifact admitted: %+v %v", admitted, err)
	}
	// Use raw fixture insert to isolate admission from external image building.
	a := tools.Artifact{BuildKey: r.WorkspaceBuildKey, Kind: tools.ArtifactWorkspaceEnvironment, Status: tools.ArtifactReady, Platform: r.Platform, BaseImage: r.BaseImage, BuildInput: []byte("fixture"), BuildInputDigest: r.BuildInputDigest, LocalImage: r.LocalImage, Image: r.WorkspaceImage, Environment: &r, Generation: 1, CreatedAt: now, UpdatedAt: now}
	if _, err := s.database.Collection(ToolArtifactsCollection).InsertOne(ctx, a); err != nil {
		t.Fatal(err)
	}
	admitted, err = s.EnvironmentProfileForAdmission(ctx, p.OwnerID, p.ID)
	if err != nil || !admitted.ReadyForCreate(later) {
		t.Fatalf("verified artifact not admitted: %+v %v", admitted, err)
	}
	if _, err := s.database.Collection(ToolArtifactsCollection).UpdateOne(ctx, bson.M{"_id": a.BuildKey}, bson.M{"$set": bson.M{"status": tools.ArtifactFailed}}); err != nil {
		t.Fatal(err)
	}
	admitted, err = s.EnvironmentProfileForAdmission(ctx, p.OwnerID, p.ID)
	if err != nil || admitted.ReadyForCreate(later) {
		t.Fatalf("revoked artifact admitted: %+v %v", admitted, err)
	}
}

func TestReleaseOfOlderBuildContractWaitsForRebuild(t *testing.T) {
	s, ctx, _ := catalogIntegrationStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	p := environment.Profile{ID: "contract-profile", OwnerID: "owner", Name: "Contract", Revision: 1, Definition: environment.Definition{Tools: []environment.ToolChoice{{ID: "codex", Selector: environment.Selector{Kind: environment.SelectExact, Version: "1"}}}, Services: []environment.ServiceChoice{}}, CreatedAt: now, UpdatedAt: now}
	if err := s.CreateEnvironmentProfile(ctx, p); err != nil {
		t.Fatal(err)
	}
	r := environment.Resolution{ResolvedAt: now, Platform: "linux/amd64", BuildContract: "previous-contract", BaseImage: "base", BuildInputDigest: strings.Repeat("a", 64), Tools: []environment.Tool{{ID: "codex", Version: "1"}}, Services: []environment.Service{}, WorkspaceImage: "sha256:" + strings.Repeat("c", 64)}
	r.LocalImage = localTestImage(r.WorkspaceImage)
	r.WorkspaceBuildKey, r.EnvironmentFingerprint, _ = r.Identity()
	if ok, err := s.SetEnvironmentDesiredCAS(ctx, p.ID, 1, r, now); err != nil || !ok {
		t.Fatalf("desired %v %v", ok, err)
	}
	if ok, err := s.CompleteEnvironmentResolutionCAS(ctx, p.ID, 1, r.EnvironmentFingerprint, r, now); err != nil || !ok {
		t.Fatalf("publish %v %v", ok, err)
	}
	a := tools.Artifact{BuildKey: r.WorkspaceBuildKey, Kind: tools.ArtifactWorkspaceEnvironment, Status: tools.ArtifactReady, Platform: r.Platform, BaseImage: r.BaseImage, BuildInput: []byte("fixture"), BuildInputDigest: r.BuildInputDigest, LocalImage: r.LocalImage, Image: r.WorkspaceImage, Environment: &r, Generation: 1, CreatedAt: now, UpdatedAt: now}
	if _, err := s.database.Collection(ToolArtifactsCollection).InsertOne(ctx, a); err != nil {
		t.Fatal(err)
	}
	if admitted, err := s.EnvironmentProfileForAdmission(ctx, p.OwnerID, p.ID); err != nil || !admitted.ReadyForCreate(now) {
		t.Fatalf("verified release not admitted before the contract changed: %+v %v", admitted, err)
	}
	// After deployment the worker resolves the candidate under the new contract.
	next := r
	next.BuildContract = tools.WorkspaceBuildContract()
	next.WorkspaceImage, next.LocalImage = "", artifact.LocalImage{}
	next.ResolvedAt = now.Add(time.Second)
	next.ObservedDesiredAt, next.ObservedDesiredFingerprint, next.ObservedDesiredValidUntil = &r.ResolvedAt, r.EnvironmentFingerprint, r.ValidUntil
	next.WorkspaceBuildKey, next.EnvironmentFingerprint, _ = next.Identity()
	if ok, err := s.SetEnvironmentDesiredCAS(ctx, p.ID, 1, next, next.ResolvedAt); err != nil || !ok {
		t.Fatalf("contract desired %v %v", ok, err)
	}
	admitted, err := s.EnvironmentProfileForAdmission(ctx, p.OwnerID, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	if decision := admitted.DecideAdmission(now); decision.State != environment.AdmissionWaiting {
		t.Fatalf("older build contract was not a rebuild wait: %+v", decision)
	}
}

func TestScheduledCatalogRecoveryCoalescesAfterRestart(t *testing.T) {
	s, ctx, uri := catalogIntegrationStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	key := tools.ServiceConfig{}.ComponentKey("tools", "codex")
	requestCatalog(t, s, ctx, key, tools.CatalogRequest{Action: "ensure"}, now)
	for i := 0; i < 3; i++ {
		claim := claimCatalog(t, s, ctx, key, "worker", now)
		if ok, err := s.FailComponentCatalog(ctx, claim, tools.CatalogFailure{Code: "subprocess_failed", Retryable: true, RetryAfter: time.Second}, now); err != nil || !ok {
			t.Fatal(ok, err)
		}
		c := readCatalog(t, s, ctx, key)
		now = c.Refresh.NextAttemptAt.Add(time.Millisecond)
	}
	failed := readCatalog(t, s, ctx, key)
	if failed.Refresh.Phase != tools.CatalogFailed || failed.Refresh.ScheduledRefreshAt == nil {
		t.Fatalf("no bounded terminal schedule %+v", failed.Refresh)
	}
	restarted, err := Open(ctx, uri)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close(context.Background())
	due := *failed.Refresh.ScheduledRefreshAt
	unchanged := requestCatalog(t, restarted, ctx, key, tools.CatalogRequest{Action: "ensure"}, due)
	if unchanged.Refresh.Generation != failed.Refresh.Generation {
		t.Fatal("ensure reset failed work")
	}
	early := requestCatalog(t, restarted, ctx, key, tools.CatalogRequest{Action: "refresh", ExpectedGeneration: failed.Refresh.Generation}, due.Add(-time.Millisecond))
	if early.Refresh.Generation != failed.Refresh.Generation {
		t.Fatal("scheduled cooldown bypassed")
	}
	var wg sync.WaitGroup
	results := make(chan tools.ComponentCatalog, 12)
	errs := make(chan error, 12)
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := restarted.RequestComponentCatalog(ctx, key, tools.CatalogRequest{Action: "refresh", ExpectedGeneration: failed.Refresh.Generation}, due)
			results <- c
			errs <- err
		}()
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	for c := range results {
		if c.Refresh.Generation != failed.Refresh.Generation+1 || c.Refresh.Phase != tools.CatalogQueued {
			t.Fatalf("duplicate recovery %+v", c.Refresh)
		}
	}
	claim := claimCatalog(t, restarted, ctx, key, "recovered-worker", due)
	release := tools.ComponentRelease{Version: "2", SourceIdentity: "codex@2"}
	if ok, err := restarted.PublishComponentCatalogChunk(ctx, claim, tools.CatalogChunk{Releases: []tools.ComponentRelease{release}, Latest: &tools.ComponentLatest{Release: release, ObservedAt: due, ValidUntil: due.Add(time.Hour)}, Complete: true}, due); err != nil || !ok {
		t.Fatal(ok, err)
	}
	recovered := readCatalog(t, restarted, ctx, key)
	if !recovered.Fresh(due) || recovered.Refresh.Phase != tools.CatalogIdle {
		t.Fatalf("not recovered %+v", recovered)
	}
}

func TestWorkspaceCapabilityRetryBindsExactArtifact(t *testing.T) {
	store, ctx := openCandidateStore(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	f := candidateFixture{store: store, ctx: ctx, now: now, owner: "owner"}
	profile, _ := f.published(t, "capability-retry")
	a, err := store.Artifact(ctx, profile.Ready.WorkspaceBuildKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.database.Collection(ToolArtifactsCollection).UpdateOne(ctx, bson.M{"_id": a.BuildKey}, bson.M{"$set": bson.M{
		"capability_retry_pending": true, "capability_retry_next_attempt_at": now,
	}}); err != nil {
		t.Fatal(err)
	}
	retry, ok, err := store.ClaimArtifactCapabilityRetry(ctx, "worker", time.Minute)
	if err != nil || !ok || retry.BuildKey != a.BuildKey {
		t.Fatalf("workspace retry was not claimed: %q %t %v", retry.BuildKey, ok, err)
	}
	proof := tools.ArtifactEvidence{SchemaVersion: tools.CapabilityEvidenceVersion, Kind: a.Kind, BuildKey: a.BuildKey,
		Image: a.Image, LocalImage: a.LocalImage, Platform: a.Platform, BaseImage: a.BaseImage,
		BuildContract: a.Environment.BuildContract, BuildInputDigest: a.BuildInputDigest, EnvironmentFingerprint: a.Environment.EnvironmentFingerprint,
		ProbeProfile: tools.CodexProbeProfileV3, Codex: &tools.CodexCapabilityReport{PlainTUI: tools.CapabilityResult{Status: tools.CapabilityVerified}},
	}
	for _, tc := range []struct {
		digest string
		want   bool
	}{
		{"another-build-input", false},
		{a.BuildInputDigest, true},
	} {
		proof.BuildInputDigest = tc.digest
		encoded, err := json.Marshal(proof)
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := store.CompleteArtifactCapabilityRetry(ctx, a.BuildKey, "worker", retry.CapabilityRetryGeneration, string(encoded), 0); err != nil || ok != tc.want {
			t.Fatalf("workspace retry completion: %t, want %t, error %v", ok, tc.want, err)
		}
	}
	a, err = store.Artifact(ctx, a.BuildKey)
	if err != nil || a.CapabilityRetryPending || a.CodexCapabilities == nil || a.CodexCapabilities.PlainTUI.Status != tools.CapabilityVerified {
		t.Fatalf("verified workspace did not clear its retry: %+v %v", a, err)
	}
}
