package tools

import (
	"context"
	"errors"
	"os/exec"
	"time"

	"golang.org/x/sys/unix"
)

type materializationRecoveryRepository interface {
	DeferArtifactMaterialization(context.Context, Artifact, bool, time.Time) (bool, error)
}

type materializationPending struct {
	drained bool
	cause   error
}

func (*materializationPending) Error() string {
	return "The prior build outcome is still being recovered."
}
func (e *materializationPending) Unwrap() error {
	return &ClassifiedError{Class: FailureInfrastructure, Code: "artifact_materialization_pending",
		Stage: "materializing", Message: e.Error(), Err: e.cause}
}

func (a *MaterializationAttempt) HasManagedDrainFence() bool {
	return a != nil && a.Dispatched && !a.Finished && a.Candidate == nil && a.Output == nil &&
		immutableDependencyID.MatchString("sha256:"+a.BuilderContainerID)
}

func (b BuildxBuilder) drainMissingManagedOutput(ctx context.Context, a Artifact, attempt *MaterializationAttempt) (bool, error) {
	// A runnable attempt can still recover a late canonical image. Do not
	// clean it merely because the exporter was no longer visible at dispatch.
	if !b.ManagedBuilder || !attempt.HasManagedDrainFence() {
		return false, nil
	}
	return b.withDrainedManagedAttempt(ctx, a, attempt, func(ctx context.Context) (bool, error) {
		if _, missing, err := b.inspectArtifactImage(ctx, attempt.Locator); err != nil || !missing {
			return false, err
		}
		if err := b.cleanupManagedOutput(ctx, a, attempt); err != nil {
			return false, err
		}
		return b.confirmManagedAttemptClean(ctx, a, attempt)
	})
}

func (b BuildxBuilder) cleanupDrainedManagedAttempt(ctx context.Context, a Artifact, attempt *MaterializationAttempt) (bool, error) {
	return b.withDrainedManagedAttempt(ctx, a, attempt, func(ctx context.Context) (bool, error) {
		// A terminal generation cannot adopt a late canonical image. Re-read
		// each exact alias and its labels before untagging only that reference.
		for _, ref := range []string{attempt.Locator, managedOutputAlias(attempt)} {
			local, missing, err := b.inspectArtifactImage(ctx, ref)
			if err != nil {
				return false, err
			}
			if missing {
				continue
			}
			if err := b.verifyCleanupAttempt(ctx, a, attempt); err != nil {
				return false, err
			}
			verified, err := b.inspectAttemptReference(ctx, a, attempt, ref)
			if err != nil {
				return false, err
			}
			if local.ImageID != verified.ImageID || local.Platform != verified.Platform {
				return false, errors.New("managed cleanup alias changed after inspection")
			}
			if _, err := runOwnedCommand(ctx, exec.Command(b.buildxCLI(), "image", "rm", "--no-prune", ref)); err != nil {
				return false, err
			}
		}
		return b.confirmManagedAttemptClean(ctx, a, attempt)
	})
}

func (b BuildxBuilder) confirmManagedAttemptClean(ctx context.Context, a Artifact, attempt *MaterializationAttempt) (bool, error) {
	if err := b.cleanupAttemptAliases(ctx, a, attempt); err != nil {
		return false, err
	}
	for _, ref := range []string{attempt.Locator, managedOutputAlias(attempt)} {
		if _, missing, err := b.inspectArtifactImage(ctx, ref); err != nil || !missing {
			return false, err
		}
	}
	return true, nil
}

func (b BuildxBuilder) withDrainedManagedAttempt(ctx context.Context, a Artifact, attempt *MaterializationAttempt, reconcile func(context.Context) (bool, error)) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, managedDrainBudget)
	defer cancel()
	if err := b.verifyCleanupAttempt(ctx, a, attempt); err != nil {
		return false, err
	}
	m, err := b.managedBuilder()
	if err != nil {
		return false, err
	}
	unlock, err := m.acquire(ctx, unix.LOCK_EX)
	if err != nil {
		return false, err
	}
	defer unlock()
	_, before, err := b.currentManagedBuilder(ctx)
	if err != nil || before.ID != attempt.BuilderContainerID || before.State.StartedAt == "" {
		return false, err
	}
	if err := b.waitManagedDrain(ctx, m.name); err != nil {
		return false, err
	}
	sameIncarnation := func() error {
		after, err := b.inspectManagedContainer(ctx, m)
		if err != nil {
			return err
		}
		if after == nil || !after.State.Running || after.ID != before.ID || after.State.StartedAt != before.State.StartedAt {
			return errors.New("managed BuildKit incarnation changed during recovery")
		}
		return b.verifyCleanupAttempt(ctx, a, attempt)
	}
	if err := sameIncarnation(); err != nil {
		return false, err
	}
	if complete, err := reconcile(ctx); err != nil || !complete {
		return false, err
	}
	if err := sameIncarnation(); err != nil {
		return false, err
	}
	return true, nil
}
