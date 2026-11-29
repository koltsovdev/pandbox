package integrations

import (
	"context"
	"errors"
	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/session"
	"log/slog"
	"time"
)

func (s *Service) prepareClaudeCheck(ctx context.Context, owner string, check *claudeCheck) (session.Record, string) {
	var reason string
	profile, err := s.claudeCheckRepository.EnvironmentProfile(ctx, owner, environment.DefaultProfileID)
	if err != nil {
		reason = "default_unavailable"
		return session.Record{}, reason
	}
	if !profile.ReadyForCreate(time.Now()) {
		reason = "default_preparing"
		return session.Record{}, reason
	}
	// No agent selection/terminal intent: ordinary empty workspace admission
	// deliberately bypasses the launch gate for a previously rejected token.
	sandbox, err := s.claudeCheckSessions.Create(ctx, session.CreateRequest{OwnerID: owner, ProfileID: profile.ID, ProfileRevision: profile.Revision, ReleaseID: profile.Ready.ReleaseID(), IdempotencyKey: check.ID, TaskDescription: "Проверка подключения Claude", LaunchMode: session.LaunchHeadless})
	if sandbox.ID != "" {
		s.claudeLog(ctx, owner, "prepare", "created", check.Revision, check.ID, err, slog.String("sandbox_id", sandbox.ID))
		check.SessionID = sandbox.ID
		if saveErr := s.updateClaudeCheck(ctx, owner, *check, func(c *claudeConnection) { c.Check.SessionID = sandbox.ID }); saveErr != nil {
			reason = "check_state_failed"
			return session.Record{}, reason
		}
	}
	if err != nil {
		reason = "sandbox_creation_failed"
		var preparation *session.EnvironmentPreparationError
		var limit *session.SandboxLimitError
		if errors.As(err, &preparation) {
			reason = "default_preparing"
		}
		if errors.As(err, &limit) {
			reason = "sandbox_capacity"
		}
		s.claudeLog(ctx, owner, "prepare", reason, check.Revision, check.ID, err)
		return session.Record{}, reason
	}

	return s.waitClaudeCheck(ctx, owner, *check, sandbox)
}
func (s *Service) waitClaudeCheck(ctx context.Context, owner string, check claudeCheck, sandbox session.Record) (session.Record, string) {
	var reason string
	var err error
	readyCtx, readyCancel := context.WithTimeout(ctx, 45*time.Second)
	defer readyCancel()
	changed, unwatch := s.watchClaudeSession(owner)
	defer unwatch()
	// Subscribe before reading: a completion between Create and this wait must
	// not be lost, even if its notification has already been delivered.
	for {
		sandbox, err = s.claudeCheckSessions.Get(readyCtx, owner, check.SessionID)
		if err != nil {
			return session.Record{}, "sandbox_unavailable"
		}
		if sandbox.IsReadyForWork() && sandbox.RuntimeReachable {
			break
		}
		if sandbox.Status != session.StateProvisioning && sandbox.Status != session.StateReady {
			reason = "sandbox_preparation_failed"
			return session.Record{}, reason
		}
		select {
		case <-readyCtx.Done():
			reason = "sandbox_timeout"
			return session.Record{}, reason
		case <-changed:
		}
	}
	hasClaude := false
	for _, tool := range sandbox.Tools {
		if tool.Name == "claude" {
			hasClaude = true
		}
	}
	if !hasClaude {
		reason = "default_missing_claude"
		return session.Record{}, reason
	}

	return sandbox, ""
}
