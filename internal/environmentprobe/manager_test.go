package environmentprobe

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/koltsovdev/pandbox/internal/environment"
	appRuntime "github.com/koltsovdev/pandbox/internal/runtime"
	"github.com/koltsovdev/pandbox/internal/session"
	"github.com/koltsovdev/pandbox/internal/tools"
)

func TestConfirmationFencesPromotionAndAlwaysDeletesAcceptedProbe(t *testing.T) {
	for _, tc := range []struct {
		name      string
		permanent bool
		checkFail bool
		cancel    bool
		change    bool
		want      []string
	}{
		{"publish after runtime checks", false, false, false, false, []string{"create", "check", "confirm", "publish", "delete"}},
		{"materialization failure", true, false, false, false, []string{"create", "delete"}},
		{"canceled request", false, false, true, false, []string{"create", "delete"}},
		{"artifact generation changed", false, false, false, true, nil},
		{"runtime check failed", false, true, false, false, []string{"create", "check", "delete"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture, req := probeFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fixture.permanent = tc.permanent
			if tc.checkFail {
				fixture.checkOutput = `{"check":"git-config"}`
			}
			if tc.cancel {
				fixture.cancel = cancel
			}
			if tc.change {
				fixture.artifact.Generation++
			}
			manager := Manager{Scope: session.EnvironmentProbeScope{InstallationID: "installation", Generation: 1}, Store: fixture, Sessions: fixture, Runtime: fakeAgent{fixture}, Logger: slog.Default()}
			result := manager.Confirm(ctx, req)
			if !reflect.DeepEqual(fixture.calls, tc.want) {
				t.Fatalf("confirmation order = %v, want %v", fixture.calls, tc.want)
			}
			if tc.permanent && result.Code != "sandbox_provisioning_failed" {
				t.Fatalf("provisioning failure = %+v", result)
			}
			if tc.change && !result.Stale {
				t.Fatalf("stale artifact result = %+v", result)
			}
			wantPublished := !tc.permanent && !tc.checkFail && !tc.cancel && !tc.change
			if result.Published != wantPublished || (fixture.profile.Ready.LocalImage == req.Artifact.LocalImage) != wantPublished {
				t.Fatalf("promotion = %+v, ready = %+v", result, fixture.profile.Ready)
			}
		})
	}
}

func TestConfirmationRejectsCheckWithoutLoggingSandboxReceipt(t *testing.T) {
	fixture, req := probeFixture(t)
	const check = "arbitrary:fixture-value"
	fixture.checkOutput = `{"check":"` + check + `"}`
	var log strings.Builder
	manager := Manager{Scope: session.EnvironmentProbeScope{InstallationID: "installation", Generation: 1},
		Store: fixture, Sessions: fixture, Runtime: fakeAgent{fixture}, Logger: slog.New(slog.NewTextHandler(&log, nil))}

	result := manager.Confirm(t.Context(), req)
	if result.Code != "sandbox_confirmation_check_failed" || !strings.Contains(result.Reason, check) {
		t.Fatalf("expected the sandbox receipt to reject the probe: %+v", result)
	}
	if got := log.String(); strings.Contains(got, check) ||
		!strings.Contains(got, "stage=workspace_checks reason_code=sandbox_confirmation_check_failed") {
		t.Fatalf("unexpected confirmation log: %s", got)
	}
}

func TestConfirmationRecoversUnacceptedDeleteBeforeCreatingAnotherProbe(t *testing.T) {
	ctx := t.Context()
	fixture, req := probeFixture(t)
	scope := session.EnvironmentProbeScope{InstallationID: "installation", Generation: 1}
	key, err := scope.NewKey()
	if err != nil {
		t.Fatal(err)
	}
	id := strings.Repeat("a", 24)
	repo := &probeCleanupRepository{record: session.Record{
		ID: id, OwnerID: session.EnvironmentProbeOwner, IdempotencyKey: key,
		Status: session.StateReady, Lifecycle: session.NewLifecycle(id, time.Now()),
	}}
	// Only the session repository's delete admission and reads are used here.
	dependencies := struct {
		appRuntime.SandboxRuntime
		appRuntime.ProvisioningRuntime
		session.Provisioner
		session.ImageResolver
	}{}
	service, err := session.NewServiceWithMutationContext(ctx, repo, dependencies, dependencies, dependencies, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	sessions := &probeCleanupSessions{Service: service, fixture: fixture}
	manager := Manager{Scope: scope, Store: fixture, Sessions: sessions, Runtime: fakeAgent{fixture}, Logger: slog.Default()}
	if err := service.DeleteEnvironmentProbe(ctx, key); err == nil || repo.record.Lifecycle.PendingDelete != nil {
		t.Fatalf("the initial delete was not rejected: %v", err)
	}
	repo.listErr = context.DeadlineExceeded
	if result := manager.Confirm(ctx, req); result.Code != "sandbox_confirmation_unavailable" || !result.Retryable {
		t.Fatalf("inventory failure was not reported as unavailable: %+v", result)
	}
	repo.listErr = nil
	for range 2 {
		result := manager.Confirm(ctx, req)
		intent := repo.record.Lifecycle.PendingDelete
		if result.Code != "sandbox_confirmation_busy" || !result.Retryable || sessions.creates != 0 ||
			repo.deletes != 2 || intent == nil || !intent.Force || intent.OperationID == "" {
			t.Fatalf("expected a durable delete and busy while it drains: result=%+v creates=%d deletes=%d intent=%+v",
				result, sessions.creates, repo.deletes, intent)
		}
	}
	repo.record.Status = session.StateDeleted
	repo.record.Lifecycle.PendingDelete = nil
	if result := manager.Confirm(ctx, req); !result.Published || sessions.creates != 1 {
		t.Fatalf("confirmation did not resume after the tombstone: %+v creates=%d", result, sessions.creates)
	}
}

type probeCleanupSessions struct {
	*session.Service
	fixture *probeTestStore
	creates int
}

func (s *probeCleanupSessions) CreateEnvironmentProbe(ctx context.Context, profile environment.Profile, candidate environment.Resolution, key string) (session.Record, error) {
	s.creates++
	return s.fixture.CreateEnvironmentProbe(ctx, profile, candidate, key)
}

type probeCleanupRepository struct {
	session.LifecycleRepository
	record  session.Record
	deletes int
	listErr error
}

func (r *probeCleanupRepository) SessionByID(_ context.Context, id string) (session.Record, error) {
	if id != r.record.ID {
		return session.Record{}, session.ErrNotFound
	}
	return r.record, nil
}

func (r *probeCleanupRepository) SessionByIdempotencyKey(ctx context.Context, key string) (session.Record, error) {
	if key != r.record.IdempotencyKey {
		return session.Record{}, session.ErrNotFound
	}
	return r.SessionByID(ctx, r.record.ID)
}

func (r *probeCleanupRepository) ListSessions(_ context.Context, owner string) ([]session.Record, error) {
	if r.listErr != nil || owner != r.record.OwnerID || r.record.Status == session.StateDeleted {
		return nil, r.listErr
	}
	return []session.Record{r.record}, nil
}

func (r *probeCleanupRepository) ListRecoverableSessions(ctx context.Context) ([]session.Record, error) {
	return r.ListSessions(ctx, r.record.OwnerID)
}

func (r *probeCleanupRepository) RequestSessionDeletion(_ context.Context, id, operation string, force bool, now time.Time) (session.LifecycleWriteOutcome, error) {
	if id != r.record.ID || !force {
		return session.LifecycleConflict, errors.New("unexpected deletion request")
	}
	r.deletes++
	if r.deletes == 1 {
		return session.LifecycleConflict, errors.New("deletion write was rejected")
	}
	r.record.Lifecycle.PendingDelete = &session.DeleteIntent{OperationID: operation, Force: force, RequestedAt: now}
	return session.LifecycleApplied, nil
}

func TestConfirmationPassesSelectedMiseCommandsToSandbox(t *testing.T) {
	fixture, req := probeFixture(t,
		environment.Tool{ID: "ripgrep", Backend: "aqua:BurntSushi/ripgrep", Version: "15.1.0"},
		environment.Tool{ID: "jq", Backend: "aqua:jqlang/jq", Version: "1.8.1"},
		environment.Tool{ID: "dotnet-core", Backend: "core:dotnet", Version: "8.0.419"},
	)
	fixture.registry.Entries = []tools.MiseRegistryEntry{
		{ID: "ripgrep", Bins: []string{"rg"}},
		{ID: "jq"},
		{ID: "dotnet-core", Backend: "core:dotnet", Bins: []string{}},
		{ID: "fd", Bins: []string{"fd"}},
	}
	manager := Manager{Scope: session.EnvironmentProbeScope{InstallationID: "installation", Generation: 1}, Store: fixture, Sessions: fixture, Runtime: fakeAgent{fixture}, Logger: slog.Default()}
	result := manager.Confirm(t.Context(), req)
	want := map[string][]string{"ripgrep": {"rg"}, "jq": nil, "dotnet-core": {"dotnet"}}
	if !result.Published || !reflect.DeepEqual(fixture.checkInput.MiseCommands, want) {
		t.Fatalf("confirmation = %+v, mise commands = %v, want %v", result, fixture.checkInput.MiseCommands, want)
	}
}

func probeFixture(t *testing.T, selected ...environment.Tool) (*probeTestStore, environment.ProbeRequest) {
	t.Helper()
	now := time.Now().UTC()
	image := artifact.LocalImage{EngineID: "engine", ImageID: "sha256:" + strings.Repeat("a", 64), Platform: "linux/arm64"}
	desired := environment.Resolution{Platform: image.Platform, BaseImage: "base", BuildInputDigest: "inputs", BuildContract: "contract", ResolvedAt: now, Tools: selected}
	desired.WorkspaceBuildKey, desired.EnvironmentFingerprint, _ = desired.Identity()
	req := environment.ProbeRequest{
		ProfileID: "profile", OwnerID: "owner", Revision: 3, Fingerprint: desired.EnvironmentFingerprint, Claimant: "worker", Fence: 2,
		Artifact: artifact.Ref{BuildKey: desired.WorkspaceBuildKey, Generation: 4, LocalImage: image},
	}
	profileJSON := `{"uid":1000,"path":"/usr/bin"}`
	digest := sha256.Sum256([]byte(profileJSON))
	proof := tools.ArtifactEvidence{
		SchemaVersion: tools.CapabilityEvidenceVersion, Kind: tools.ArtifactWorkspaceEnvironment, BuildKey: desired.WorkspaceBuildKey,
		Image: image.ImageID, LocalImage: image, Platform: image.Platform, BaseImage: desired.BaseImage, BuildContract: desired.BuildContract,
		BuildInputDigest: desired.BuildInputDigest, EnvironmentFingerprint: desired.EnvironmentFingerprint,
		Workspace: &tools.WorkspaceVerification{Image: image.ImageID, Platform: image.Platform, ProfileJSON: profileJSON,
			ProfileDigest: hex.EncodeToString(digest[:]), Checks: []tools.WorkspaceCheck{{ID: "process-profile", Component: "Process profile", Status: tools.CapabilityVerified}}},
	}
	for _, tool := range selected {
		proof.Workspace.Checks = append(proof.Workspace.Checks, tools.WorkspaceCheck{
			ID: "installed:" + tool.ID, Component: tool.ID, Backend: tool.Backend, Version: tool.Version, Status: tools.CapabilityVerified,
		})
	}
	evidence, err := json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	return &probeTestStore{
		t: t,
		profile: environment.Profile{ID: req.ProfileID, OwnerID: req.OwnerID, Revision: req.Revision, Desired: &desired, Ready: &environment.Resolution{WorkspaceImage: "previous"},
			Work: &environment.PreparationWork{Stage: environment.SandboxConfirmationWorkStage, Target: req.Target(), Phase: "running",
				Claimant: req.Claimant, Fence: req.Fence, LeaseUntil: now.Add(time.Minute), Deadline: now.Add(time.Minute)}},
		artifact: tools.Artifact{Kind: tools.ArtifactWorkspaceEnvironment, Status: tools.ArtifactReady, BuildKey: req.Artifact.BuildKey, Generation: req.Artifact.Generation,
			Image: image.ImageID, LocalImage: image, Platform: image.Platform, BaseImage: desired.BaseImage, BuildInputDigest: desired.BuildInputDigest, Environment: &desired, Evidence: string(evidence)},
	}, req
}

type probeTestStore struct {
	t           *testing.T
	profile     environment.Profile
	artifact    tools.Artifact
	calls       []string
	key         string
	permanent   bool
	checkOutput string
	cancel      context.CancelFunc
	registry    tools.MiseRegistryState
	checkInput  workspaceCheckInput
}

func (s *probeTestStore) EnvironmentProfile(context.Context, string, string) (environment.Profile, error) {
	return s.profile, nil
}

func (s *probeTestStore) Artifact(context.Context, string) (tools.Artifact, error) {
	return s.artifact, nil
}

func (s *probeTestStore) MiseRegistry(context.Context) (tools.MiseRegistryState, error) {
	return s.registry, nil
}

func (s *probeTestStore) ConfirmArtifact(_ context.Context, ref artifact.Ref) (tools.ConfirmOutcome, error) {
	s.calls = append(s.calls, "confirm")
	if ref.Generation != s.artifact.Generation || ref.LocalImage != s.artifact.LocalImage {
		s.t.Fatal("confirmed another artifact")
	}
	return tools.ArtifactConfirmed, nil
}

func (s *probeTestStore) CompleteEnvironmentResolutionCAS(_ context.Context, id string, rev int64, fp string, r environment.Resolution, _ time.Time) (bool, error) {
	s.calls = append(s.calls, "publish")
	if id != s.profile.ID || rev != s.profile.Revision || fp != s.profile.Desired.EnvironmentFingerprint ||
		r.LocalImage != s.artifact.LocalImage || r.ArtifactGeneration != s.artifact.Generation ||
		r.PreparationTarget != s.profile.Work.Target || r.PreparationFence != s.profile.Work.Fence {
		s.t.Fatalf("published a different binding: %+v", r)
	}
	s.profile.Ready = &r
	return true, nil
}

func (*probeTestStore) ReconcileEnvironmentProbeCleanup(context.Context, session.EnvironmentProbeScope) (bool, error) {
	return false, nil
}

func (s *probeTestStore) CreateEnvironmentProbe(ctx context.Context, _ environment.Profile, r environment.Resolution, key string) (session.Record, error) {
	s.calls = append(s.calls, "create")
	s.key = key
	if s.cancel != nil {
		s.cancel()
		return session.Record{}, ctx.Err()
	}
	if s.permanent {
		return session.Record{Status: session.StateFailed}, errors.New("a private materialization error")
	}
	return session.Record{ID: "probe", Status: session.StateReady, RuntimeReachable: true, Environment: &r, Lifecycle: session.Lifecycle{
		Provision: session.ProvisionLifecycle{Spec: session.FrozenProvisionSpec{Preparation: session.PreparationPlan{
			GitAccess: []session.GitAccess{{Source: "github", Host: "github.com"}, {Source: "gitlab", Host: "gitlab.com"}},
		}}},
	}}, nil
}

func (s *probeTestStore) DeleteEnvironmentProbe(ctx context.Context, key string) error {
	s.calls = append(s.calls, "delete")
	if ctx.Err() != nil || key == "" || key != s.key {
		s.t.Fatalf("cleanup lost its independent context or create identity: %v", ctx.Err())
	}
	return nil
}

type fakeAgent struct{ fixture *probeTestStore }

func (f fakeAgent) OpenAgent(context.Context, appRuntime.Sandbox) (appRuntime.AgentBridge, error) {
	return &fakeBridge{fixture: f.fixture}, nil
}

type fakeBridge struct {
	fixture *probeTestStore
	reply   map[string]any
}

func (*fakeBridge) Close() error { return nil }

func (*fakeBridge) Identity() appRuntime.AgentIdentity {
	return appRuntime.AgentIdentity{
		Protocol: appRuntime.AgentProtocolV1, Contract: appRuntime.CurrentContractDigest(),
		Capabilities: appRuntime.CurrentCapabilities(), VTProfile: appRuntime.VTProfileV1,
		ProcessProfile: &appRuntime.ProcessProfile{Version: 1, ID: "sandbox-user-v1", Digest: strings.Repeat("a", 64),
			User: "sandbox", UID: 1000, GID: 1000, Home: "/home/sandbox", Shell: "/bin/bash", Path: "/opt/pandbox/tools/bin:/usr/bin:/bin", Locale: "C.UTF-8"},
	}
}

func (b *fakeBridge) Send(_ context.Context, value any) error {
	msg := value.(map[string]any)
	id := msg["execution_id"]
	switch msg["type"] {
	case "execution.start":
		b.fixture.calls = append(b.fixture.calls, "check")
		argv := msg["argv"].([]string)
		if err := json.Unmarshal([]byte(argv[len(argv)-1]), &b.fixture.checkInput); err != nil {
			return err
		}
		b.reply = map[string]any{"type": "execution.start.result", "request_id": msg["request_id"],
			"execution": map[string]any{"id": id, "status": "running"}}
	case "execution.subscribe":
		status, exitCode, output := "succeeded", 0, `{"ok":true}`
		if b.fixture.checkOutput != "" {
			status, exitCode, output = "failed", 1, b.fixture.checkOutput
		}
		b.reply = map[string]any{"type": "execution.subscribe.result", "request_id": msg["request_id"],
			"execution": map[string]any{"id": id, "status": status, "output_complete": true, "exit_code": exitCode},
			"output": map[string]any{"chunks": []any{map[string]any{"cursor": 1, "stream": "stdout",
				"data": base64.StdEncoding.EncodeToString([]byte(output))}}, "has_more": false, "next_cursor": 1}}
	default:
		return errors.New("unexpected runtime command")
	}
	return nil
}

func (b *fakeBridge) Receive(_ context.Context, reply any) error {
	encoded, err := json.Marshal(b.reply)
	if err != nil {
		return err
	}
	return json.Unmarshal(encoded, reply)
}
