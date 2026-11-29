package docker

import (
	"context"
	"errors"
	"time"

	"github.com/koltsovdev/pandbox/internal/preparationlimits"
	appRuntime "github.com/koltsovdev/pandbox/internal/runtime"
	"github.com/moby/moby/client"
)

// PreparationResourceEvents observes an owned confirmation even if its agent
// is unresponsive. Read-only diagnostics may never restart it.
func (r *Runtime) PreparationResourceEvents(ctx context.Context, sandbox appRuntime.Sandbox) (preparationlimits.Events, error) {
	inspected, err := r.engine.ContainerInspect(ctx, sandbox.ContainerID, client.ContainerInspectOptions{})
	if err != nil {
		return preparationlimits.Events{}, err
	}
	container := inspected.Container
	if container.ID != sandbox.ContainerID || container.Config == nil || container.State == nil {
		return preparationlimits.Events{}, appRuntime.ErrSandboxIdentityMismatch
	}
	labels := container.Config.Labels
	if labels[environmentConfirmationLabel] != "true" ||
		r.verifyResourceLabels(labels, sandbox.SessionID, workspaceRole, sandbox.OperationID, sandbox.SpecFingerprint) != nil ||
		(sandbox.ImageID != "" && sandbox.ImageID != container.Image) {
		return preparationlimits.Events{}, appRuntime.ErrSandboxIdentityMismatch
	}
	if container.State.OOMKilled {
		return preparationlimits.Events{OOMKilled: true}, nil
	}
	if !container.State.Running {
		return preparationlimits.Events{}, appRuntime.ErrSandboxContainerStopped
	}
	result, err := r.RunReadOnly(ctx, sandbox, appRuntime.RunRequest{
		Argv:    []string{"/usr/bin/timeout", "--signal=KILL", "1s", "/bin/sh", "-c", preparationlimits.ReadEventsCommand},
		Timeout: 1500 * time.Millisecond,
	})
	if err != nil {
		return preparationlimits.Events{}, err
	}
	if result.ExitCode != 0 {
		return preparationlimits.Events{}, errors.New("could not read confirmation resource counters")
	}
	return preparationlimits.ParseEvents(string(result.Stdout))
}
