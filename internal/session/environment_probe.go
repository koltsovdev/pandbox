package session

import (
	"context"
	"errors"
	"regexp"
	"strconv"
	"strings"

	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/repositories"
)

// EnvironmentProbeOwner is reserved for Manager-owned profile confirmation.
const EnvironmentProbeOwner = "internal-environment-probe"

// EnvironmentProbeScope binds the ordinary session key to the Manager that
// created it. A successor can recognize abandoned probes from session records
// alone, without recovering the confirmation attempt.
type EnvironmentProbeScope struct {
	InstallationID string
	Generation     int64
}

var probeSessionID = regexp.MustCompile(`^[a-f0-9]{24}$`)

func (p EnvironmentProbeScope) NewKey() (string, error) {
	if p.InstallationID == "" || p.Generation < 1 {
		return "", errors.New("environment confirmation requires a Manager identity")
	}
	nonce, err := newSessionID()
	if err != nil {
		return "", err
	}
	return "environment-probe." + p.InstallationID + "." + strconv.FormatInt(p.Generation, 10) + "." + nonce, nil
}

func (p EnvironmentProbeScope) orphaned(r Record) bool {
	generation := p.probeGeneration(r)
	return generation > 0 && generation < p.Generation
}

func (p EnvironmentProbeScope) probeGeneration(r Record) int64 {
	if p.InstallationID == "" || r.OwnerID != EnvironmentProbeOwner || !probeSessionID.MatchString(r.ID) ||
		r.Lifecycle.Provision.OperationID != "provision-"+r.ID {
		return 0
	}
	key, ok := strings.CutPrefix(r.IdempotencyKey, "environment-probe."+p.InstallationID+".")
	if !ok {
		return 0
	}
	generation, nonce, ok := strings.Cut(key, ".")
	n, err := strconv.ParseInt(generation, 10, 64)
	if !ok || err != nil || generation != strconv.FormatInt(n, 10) || n < 1 || !probeSessionID.MatchString(nonce) {
		return 0
	}
	return n
}

// CreateEnvironmentProbe shares session allocation and provisioning with Create.
// Its caller must first check the candidate against the current profile claim
// and artifact. Public Create has no way to select this path.
func (s *Service) CreateEnvironmentProbe(ctx context.Context, profile environment.Profile, candidate environment.Resolution, key string) (Record, error) {
	profile.Definition = profile.TargetDefinition()
	profile.Ready = &candidate
	request := CreateRequest{
		OwnerID: EnvironmentProbeOwner, IdempotencyKey: key,
		ProfileID: profile.ID, ProfileRevision: profile.Revision,
		Capabilities:                  []string{repositories.SourceGitHub, repositories.SourceGitLab},
		ExcludeFromRecentRepositories: true,
	}
	record, err := s.create(ctx, request, &profile)
	if err != nil {
		return record, err
	}
	controller, err := s.lifecycleController()
	if err != nil {
		return record, err
	}
	current, completed, err := controller.Wait(ctx, record.ID, func(r Record) bool {
		if r.IsReadyForWork() || r.Lifecycle.PendingDelete != nil || r.Lifecycle.Delete != nil {
			return true
		}
		switch r.Status {
		case StateFailed, StateIncompatible, StateDeleting, StateDeleted:
			return true
		}
		// The controller still publishes the workspace context after the
		// runtime becomes Ready, even for a sandbox without a repository.
		preparation := r.Lifecycle.ProjectPreparation
		return preparation != nil && (preparation.State == "failed" || preparation.State == "canceled")
	})
	if contextErr := ctx.Err(); contextErr != nil {
		if !completed && current.ID == "" {
			current = record
		}
		return current, contextErr
	}
	return current, err
}

// ReconcileEnvironmentProbeCleanup must run under the Manager's confirmation
// lock. Any probe of this generation still present then belongs to a finished
// call. Older generations are handled by startup and the lifecycle controller.
func (s *Service) ReconcileEnvironmentProbeCleanup(ctx context.Context, scope EnvironmentProbeScope) (bool, error) {
	records, err := s.repository.ListSessions(ctx, EnvironmentProbeOwner)
	if err != nil {
		return false, err
	}
	for _, record := range records {
		if scope.Generation > 0 && scope.probeGeneration(record) == scope.Generation && !probeDeletionAccepted(record) {
			if err := s.acceptEnvironmentProbeDeletion(ctx, record); err != nil {
				return true, err
			}
		}
	}
	return len(records) > 0, nil
}

// DeleteEnvironmentProbe resolves the key even if Create lost the write reply.
func (s *Service) DeleteEnvironmentProbe(ctx context.Context, key string) error {
	record, err := s.repository.SessionByIdempotencyKey(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return s.acceptEnvironmentProbeDeletion(ctx, record)
}

func probeDeletionAccepted(record Record) bool {
	lifecycle := record.Lifecycle
	return record.Status == StateDeleted ||
		lifecycle.PendingDelete != nil && lifecycle.PendingDelete.Force && lifecycle.PendingDelete.OperationID != "" ||
		lifecycle.Delete != nil && lifecycle.Delete.Force && !lifecycle.Delete.RequestedAt.IsZero() &&
			lifecycle.Delete.OperationID != "" && lifecycle.Delete.Step.Valid()
}

// acceptEnvironmentProbeDeletion uses the ordinary delete admission write and
// leaves resource removal to the controller. A reply can race with an
// automatic cleanup or a rejected close. Confirm the stored explicit delete
// before returning, without waiting for Docker.
func (s *Service) acceptEnvironmentProbeDeletion(ctx context.Context, record Record) error {
	ctx, release := s.guardMutation(ctx)
	defer release()
	controller, err := s.lifecycleController()
	if err != nil {
		return err
	}
	for range 3 {
		if record.OwnerID != EnvironmentProbeOwner {
			return ErrNotFound
		}
		if probeDeletionAccepted(record) {
			controller.Notify(record.ID)
			return nil
		}
		operation, err := s.requestDeletion(ctx, record, true)
		current, readErr := s.Get(ctx, EnvironmentProbeOwner, record.ID)
		if readErr != nil {
			return errors.Join(err, readErr)
		}
		if probeDeletionAccepted(current) {
			controller.Notify(current.ID)
			if err == nil && operation != "" {
				controller.audit(LifecycleObservation{Action: "delete_accepted", SessionID: current.ID, OperationID: operation, Outcome: "accepted"})
			}
			return nil
		}
		if err != nil && !errors.Is(err, ErrOperationPending) && !errors.Is(err, ErrSessionBusy) {
			return err
		}
		record = current
	}
	return errors.New("environment confirmation deletion was not durably accepted")
}
