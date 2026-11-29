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
