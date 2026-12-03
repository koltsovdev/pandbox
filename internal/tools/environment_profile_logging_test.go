package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/koltsovdev/pandbox/internal/environment"
)

type profileFailureLogStore struct {
	workerRepositoryStub
	profiles []environment.Profile
	saved    bool
	lookup   bool
}

func (s *profileFailureLogStore) RecordArtifactFailure(context.Context, string, string, int64, Failure) (bool, error) {
	return s.saved, nil
}

func (s *profileFailureLogStore) VisitActiveEnvironmentProfilesByWorkspaceBuild(ctx context.Context, key string, visit func(environment.Profile)) error {
	s.lookup = s.saved && key == "shared"
	if _, bounded := ctx.Deadline(); !bounded {
		return errors.New("lookup has no deadline")
	}
	for _, profile := range s.profiles {
		visit(profile)
	}
	return errors.New("PRIVATE_LOOKUP_ERROR")
}

func TestWorkspaceFailureLoggingUsesCurrentDesiredAfterSave(t *testing.T) {
	logs := captureProfileLogs(t)
	first := &environment.Resolution{WorkspaceBuildKey: "shared", EnvironmentFingerprint: "fingerprint-a"}
	second := &environment.Resolution{WorkspaceBuildKey: "shared", EnvironmentFingerprint: "fingerprint-b"}
	changed := &environment.Resolution{WorkspaceBuildKey: "new-key", EnvironmentFingerprint: "fingerprint-c"}
	store := &profileFailureLogStore{profiles: []environment.Profile{
		{ID: "a", Name: "PRIVATE_PROFILE_ONE", Revision: 3, Desired: first},
		{ID: "b", Name: "PRIVATE_PROFILE_TWO", Revision: 5, Desired: second},
		{ID: "c", Name: "Edited", Revision: 9, Desired: changed},
	}}
	w := &Worker{repository: store, id: "worker"}
	artifact := Artifact{Kind: ArtifactWorkspaceEnvironment, BuildKey: "shared", Generation: 7, ExecutionAttempts: 2}
	failure := errors.New("workspace failed")
	if ok, err := w.failArtifact(t.Context(), artifact, failure); err != nil || ok || store.lookup ||
		len(profileLogEvents(t, logs, "environment_profile_artifact_attempt_failed")) != 0 {
		t.Fatalf("unapplied failure: %v, %v, %s", ok, err, logs)
	}
	logs.Reset()
	store.saved = true
	if ok, err := w.failArtifact(t.Context(), artifact, failure); err != nil || !ok || !store.lookup {
		t.Fatalf("failure or lookup changed its outcome: %v, %v, %v", ok, err, store.lookup)
	}
	events := profileLogEvents(t, logs, "environment_profile_artifact_attempt_failed")
	if len(events) != 2 {
		t.Fatalf("profile correlations = %v", events)
	}
	for i, want := range []struct {
		id, fingerprint string
		revision        float64
	}{
		{"a", first.EnvironmentFingerprint, 3},
		{"b", second.EnvironmentFingerprint, 5},
	} {
		event := events[i]
		if event["profile_id"] != want.id || event["profile_name"] != nil ||
			event["profile_revision"] != want.revision || event["desired_fingerprint"] != want.fingerprint ||
			event["artifact_key"] != "shared" || event["artifact_generation"] != float64(7) || event["attempt"] != float64(2) ||
			event["reason_code"] != "build_failed" {
			t.Fatalf("correlation = %v", event)
		}
	}
	if strings.Contains(logs.String(), "PRIVATE_") || len(profileLogEvents(t, logs, "environment_profile_failure_lookup_incomplete")) != 1 {
		t.Fatal(logs.String())
	}
}

type profilePublicationLogStore struct {
	environmentProfileWorkerRepository
	workerRepositoryStub
	confirm    ConfirmOutcome
	confirmErr error
	published  bool
	err        error
}

func (s *profilePublicationLogStore) ConfirmArtifact(context.Context, artifact.Ref) (ConfirmOutcome, error) {
	return s.confirm, s.confirmErr
}

func (s *profilePublicationLogStore) CompleteEnvironmentResolutionCAS(context.Context, string, int64, string, environment.Resolution, time.Time) (bool, error) {
	return s.published, s.err
}

func TestProfilePublicationLoggingFollowsConfirmationAndCAS(t *testing.T) {
	logs := captureProfileLogs(t)
	resolved := environment.Resolution{
		Platform: "linux/amd64", BaseImage: "base", BuildInputDigest: "inputs", BuildContract: "contract",
	}
	var err error
	resolved.WorkspaceBuildKey, resolved.EnvironmentFingerprint, err = resolved.Identity()
	if err != nil {
		t.Fatal(err)
	}
	a := readyWorkspaceArtifact(t, Artifact{Kind: ArtifactWorkspaceEnvironment, BuildKey: resolved.WorkspaceBuildKey,
		Environment: &resolved, BaseImage: "base", Generation: 4, Platform: resolved.Platform, BuildInputDigest: resolved.BuildInputDigest})
	previous := resolved
	previous.WorkspaceImage, previous.LocalImage = a.Image, a.LocalImage
	p := environment.Profile{ID: "profile", Name: "PRIVATE_PROFILE_NAME", Revision: 2, Desired: &resolved, Ready: &previous}
	for _, tc := range []struct {
		name       string
		confirm    ConfirmOutcome
		confirmErr error
		published  bool
		casErr     error
		outcome    string
	}{
		{"confirmed publication", ArtifactConfirmed, nil, true, nil, "published"},
		{"stale generation", ArtifactRefused, nil, true, nil, "stale_rejected"},
		{"confirmation unconfirmed", ArtifactRefused, errors.New("PRIVATE_CONFIRM_ERROR"), true, nil, "unconfirmed"},
		{"CAS rejected", ArtifactConfirmed, nil, false, nil, "stale_rejected"},
		{"CAS unconfirmed", ArtifactConfirmed, nil, false, errors.New("PRIVATE_CAS_ERROR"), "unconfirmed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs.Reset()
			store := &profilePublicationLogStore{confirm: tc.confirm, confirmErr: tc.confirmErr, published: tc.published, err: tc.casErr}
			w := &Worker{repository: store, now: time.Now}
			err := w.publishEnvironmentProfile(t.Context(), store, p, resolved, &a)
			wantErr := tc.confirmErr
			if wantErr == nil {
				wantErr = tc.casErr
			}
			if !errors.Is(err, wantErr) {
				t.Fatalf("publication error = %v", err)
			}
			events := profileLogEvents(t, logs, "environment_profile_publication")
			if len(events) != 1 || events[0]["outcome"] != tc.outcome ||
				events[0]["profile_id"] != p.ID || events[0]["profile_name"] != nil || events[0]["desired_fingerprint"] != resolved.EnvironmentFingerprint ||
				events[0]["artifact_generation"] != float64(a.Generation) || strings.Contains(logs.String(), "PRIVATE_") {
				t.Fatal(logs.String())
			}
		})
	}
	logs.Reset()
	resolved.LocalImage = a.LocalImage
	resolved.WorkspaceImage = a.Image
	p.Ready = &resolved
	p.Status = "ready"
	p.PublishedDefinition = p.TargetDefinition().PublicationDefinition()
	w := &Worker{now: time.Now}
	if err := w.publishEnvironmentProfile(t.Context(), nil, p, resolved, &a); err != nil || logs.Len() != 0 {
		t.Fatalf("already published: %v, %s", err, logs)
	}
}

func TestProfilePublicationWaitsSilentlyForConfirmationSlot(t *testing.T) {
	const event = "environment_profile_publication"
	const workerID = "worker"
	logs := captureProfileLogs(t)
	resolved := environment.Resolution{
		Platform: "linux/amd64", BaseImage: "base", BuildInputDigest: "inputs", BuildContract: "contract",
	}
	var err error
	resolved.WorkspaceBuildKey, resolved.EnvironmentFingerprint, err = resolved.Identity()
	if err != nil {
		t.Fatal(err)
	}
	a := readyWorkspaceArtifact(t, Artifact{Kind: ArtifactWorkspaceEnvironment, BuildKey: resolved.WorkspaceBuildKey,
		Environment: &resolved, BaseImage: "base", Generation: 4, Platform: resolved.Platform, BuildInputDigest: resolved.BuildInputDigest})
	pool := &runtimePreparationPool{busy: true}
	p := environment.Profile{ID: "profile", OwnerID: "owner", Revision: 1, Desired: &resolved}
	store := &countingProfileClaimStore{profileWorkerStore: &profileWorkerStore{profile: p}}
	probes := 0
	reply := environment.ProbeResult{Published: true}
	w := &Worker{id: workerID, repository: pool, now: time.Now, config: WorkerConfig{
		EnvironmentProbe: func(_ context.Context, req environment.ProbeRequest) (environment.ProbeResult, error) {
			probes++
			if req.Claimant != workerID || req.Fence == 0 || req.Artifact.LocalImage != a.LocalImage {
				t.Errorf("confirmation did not use the claimed artifact: %+v", req)
			}
			return reply, nil
		},
	}}
	publish := func() {
		t.Helper()
		if err := w.publishEnvironmentProfile(t.Context(), store, p, resolved, &a); err != nil {
			t.Fatal(err)
		}
	}
	for range 3 {
		publish()
	}
	if events := profileLogEvents(t, logs, event); len(events) != 0 || pool.requests != 3 || len(pool.stages) != 0 || pool.releases != 0 || store.claims != 0 || probes != 0 {
		t.Fatalf("queued candidate recorded an attempt: events=%v slot requests=%d updates=%v releases=%d claims=%d probes=%d", events, pool.requests, pool.stages, pool.releases, store.claims, probes)
	}
	pool.busy = false
	publish()
	if events := profileLogEvents(t, logs, event); len(events) != 1 || events[0]["outcome"] != "published" || store.claims != 1 || probes != 1 {
		t.Fatalf("available slot did not publish: events=%v claims=%d probes=%d", events, store.claims, probes)
	}
	logs.Reset()
	store.refuse = true
	publish()
	if events := profileLogEvents(t, logs, event); len(events) != 0 || store.claims != 2 || probes != 1 {
		t.Fatalf("declined claim was not deferred: events=%v claims=%d probes=%d", events, store.claims, probes)
	}
	p.Work = store.profile.Work
	p.Work.Phase = "failed"
	p.RetryRequested, p.RetryWorkFence = true, p.Work.Fence+1
	for range 3 {
		publish()
	}
	if events := profileLogEvents(t, logs, event); len(events) != 0 || pool.requests != 5 || store.claims != 2 || probes != 1 {
		t.Fatalf("parked confirmation recorded an attempt: events=%v slot requests=%d claims=%d probes=%d", events, pool.requests, store.claims, probes)
	}
	p.RetryWorkFence = p.Work.Fence
	store.refuse = false
	publish()
	if events := profileLogEvents(t, logs, event); len(events) != 1 || events[0]["outcome"] != "published" || store.claims != 3 || probes != 2 {
		t.Fatalf("matching Retry did not publish: events=%v claims=%d probes=%d", events, store.claims, probes)
	}
	logs.Reset()
	p.Work = nil
	reply = environment.ProbeResult{Retryable: true, Code: environment.ProbeBusyCode}
	publish()
	if events := profileLogEvents(t, logs, event); len(events) != 0 || probes != 3 || store.profile.Work.Phase != "retry_wait" ||
		len(store.preparationFailures) != 1 || store.preparationFailures[0].Code != environment.ProbeBusyCode {
		t.Fatalf("settled busy confirmation was not quiet: events=%v probes=%d work=%+v failures=%+v", events, probes, store.profile.Work, store.preparationFailures)
	}
}

func captureProfileLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	logs := new(bytes.Buffer)
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return logs
}

func profileLogEvents(t *testing.T, logs *bytes.Buffer, name string) []map[string]any {
	t.Helper()
	var events []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var event map[string]any
		if err := json.Unmarshal(line, &event); err != nil {
			t.Fatal(err)
		}
		if event["event"] == name {
			events = append(events, event)
		}
	}
	return events
}
