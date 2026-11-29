package tools

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/koltsovdev/pandbox/internal/diagnostics"
	"golang.org/x/sys/unix"
)

const (
	preparationProbeLease = time.Minute
	canarySweepBudget     = 8 * time.Second
	canarySweepLimit      = 16
)

type materializerRetryKey struct{}
type MaterializerProbe interface {
	CheckMaterializer(context.Context, string, bool) (string, error)
}

type preparationProbeLeaseRepository interface {
	AcquirePreparationProbe(context.Context, string, time.Duration) (bool, error)
	ReleasePreparationProbe(context.Context, string) error
}

type canaryAliasSweeper interface {
	sweepLocalCanaryAliases(context.Context) (int, error)
}

func (b BuildxBuilder) LocalCanary(ctx context.Context) (artifact.LocalImage, error) {
	markMaterializerStep(ctx, probePreflight)
	if err := b.Preflight(ctx); err != nil {
		return artifact.LocalImage{}, err
	}
	markMaterializerStep(ctx, probeEngine)
	engine, err := b.engineIdentity(ctx)
	if err != nil {
		return artifact.LocalImage{}, err
	}
	markMaterializerStep(ctx, probeCanarySetup)
	dir, err := os.MkdirTemp("", "pandbox-local-canary-")
	if err != nil {
		return artifact.LocalImage{}, err
	}
	defer os.RemoveAll(dir)
	if err := os.WriteFile(filepath.Join(dir, "Dockerfile"), []byte("FROM scratch\n"), 0600); err != nil {
		return artifact.LocalImage{}, err
	}
	a := Artifact{BuildKey: localCanaryBuildKey(b.OwnerScope), Platform: engine.Platform, Claimant: b.OwnerScope, Generation: 0}
	// An interrupted canary can leave its alias without a durable attempt to resume.
	id := sha256Hex([]byte(rand.Text()))
	a.Attempt = &MaterializationAttempt{ID: id, Locator: "pandbox-artifact:" + id, EngineID: engine.EngineID, Generation: a.Generation, Claimant: a.Claimant}
	local, err := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: dir, Arguments: []string{"--platform", engine.Platform}})
	// Installer verifies the candidate through the manager proxy before scoped cleanup.
	return local, err
}
func (b BuildxBuilder) CheckMaterializer(ctx context.Context, verified string, write bool) (string, error) {
	markMaterializerStep(ctx, probePreflight)
	if err := b.Preflight(ctx); err != nil {
		return "", err
	}
	if verified != "" && !write {
		return verified, nil
	}
	local, err := b.LocalCanary(ctx)
	if err != nil {
		return "", err
	}
	markMaterializerStep(ctx, probeCleanup)
	if err := b.CleanupLocalCanary(ctx, local); err != nil {
		return "", err
	}
	return local.ImageID, nil
}

func localCanaryBuildKey(owner string) string {
	return sha256Hex([]byte(owner + "local-canary"))
}

// The worker calls this only while it holds the preparation probe lease and
// observation mutex. Installers have a separate owner and never call it.
func (b BuildxBuilder) sweepLocalCanaryAliases(ctx context.Context) (int, error) {
	if !b.ManagedBuilder || b.OwnerScope == "" || b.OwnerScope == b.BuilderOwner {
		return 0, nil
	}
	binding, err := b.localInputTransport()
	if err != nil || binding != nil {
		return 0, err
	}
	engine, err := b.engineIdentity(ctx)
	if err != nil {
		return 0, err
	}
	key := localCanaryBuildKey(b.OwnerScope)
	binary := b.buildxCLI()
	data, err := runOwnedInspection(ctx, exec.Command(binary, "image", "ls", "--no-trunc", "--quiet",
		"--filter", "label=io.pandbox.artifact-owner="+b.OwnerScope,
		"--filter", "label=io.pandbox.artifact-build-key="+key))
	if err != nil {
		return 0, err
	}
	ids, err := parseImageIDs(data)
	if err != nil || len(ids) == 0 {
		return 0, err
	}
	m, err := b.managedBuilder()
	if err != nil {
		return 0, err
	}
	unlock, err := m.acquire(ctx, unix.LOCK_EX)
	if err != nil {
		return 0, err
	}
	defer unlock()
	// A canceled Buildx client can leave a Solve or exporter running. The
	// exclusive lock excludes new Solves but can't establish drain by itself.
	_, before, err := b.currentManagedBuilder(ctx)
	if err != nil {
		return 0, err
	}
	if before.State.StartedAt == "" {
		return 0, errors.New("canary sweep could not identify the managed builder incarnation")
	}
	if err := b.waitManagedDrain(ctx, m.name); err != nil {
		return 0, err
	}
	after, err := b.inspectManagedContainer(ctx, m)
	if err != nil {
		return 0, err
	}
	if after == nil || !after.State.Running || after.ID != before.ID || after.State.StartedAt != before.State.StartedAt {
		return 0, errors.New("canary sweep could not confirm the drained builder incarnation")
	}

	a := Artifact{Platform: engine.Platform, BuildKey: key}
	removed := 0
	for _, id := range ids[:min(len(ids), canarySweepLimit)] {
		count, err := b.sweepDrainedCanaryImage(ctx, engine, a, id)
		removed += count
		if err != nil {
			return removed, err
		}
	}
	return removed, nil
}

func (b BuildxBuilder) sweepDrainedCanaryImage(ctx context.Context, engine artifact.LocalImage, a Artifact, id string) (int, error) {
	binary := b.buildxCLI()
	out, err := runOwnedInspection(ctx, exec.Command(binary, "image", "inspect", "--format", "{{json .}}", id))
	if err != nil {
		return 0, err
	}
	var image struct {
		Id, Os, Architecture string
		RepoTags             []string
		Config               struct{ Labels map[string]string }
	}
	if err := json.Unmarshal(out, &image); err != nil {
		return 0, err
	}
	labels := image.Config.Labels
	attemptID := labels["io.pandbox.artifact-attempt"]
	if image.Id != id || image.Os+"/"+image.Architecture != engine.Platform ||
		labels["io.pandbox.artifact-owner"] != b.OwnerScope || labels["io.pandbox.artifact-build-key"] != a.BuildKey ||
		labels["io.pandbox.artifact-input"] != "" || !immutableDependencyID.MatchString("sha256:"+attemptID) {
		return 0, nil
	}
	attempt := MaterializationAttempt{ID: attemptID, EngineID: engine.EngineID, Locator: "pandbox-artifact:" + attemptID}
	removed := 0
	for _, tag := range []string{attempt.Locator, managedOutputAlias(&attempt)} {
		if !slices.Contains(image.RepoTags, tag) {
			continue
		}
		if _, err := b.inspectArtifactEngine(ctx, engine); err != nil {
			return removed, err
		}
		local, err := b.inspectAttemptReference(ctx, a, &attempt, tag)
		if err != nil {
			return removed, err
		}
		if local.ImageID != id {
			return removed, errors.New("canary alias changed after enumeration")
		}
		if _, err := runOwnedCommand(ctx, exec.Command(binary, "image", "rm", "--no-prune", tag)); err != nil {
			return removed, err
		}
		removed++
	}
	return removed, nil
}

func (w *Worker) builderMaterializerReady(ctx context.Context) error {
	w.observationMu.Lock()
	defer w.observationMu.Unlock()
	now := w.now().UTC()
	if repository, ok := w.repository.(preparationProbeLeaseRepository); ok {
		// Waiting is bounded and occupies this task's slot; the heartbeat loop is
		// independent. The lease covers both bounded preflight and canary probes.
		deadline := time.NewTimer(50 * time.Second)
		defer deadline.Stop()
		poll := time.NewTicker(100 * time.Millisecond)
		defer poll.Stop()
		for {
			acquired, err := repository.AcquirePreparationProbe(ctx, w.id, preparationProbeLease)
			if err != nil {
				return &ClassifiedError{Class: FailureInfrastructure, Code: "builder_probe_lease_unavailable",
					Stage: "dependency_check", Message: "The builder could not reserve a readiness check."}
			}
			if acquired {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-deadline.C:
				return &ClassifiedError{Class: FailureInfrastructure, Code: "builder_probe_busy", Stage: "dependency_check", Message: "Checking preparation state"}
			case <-poll.C:
			}
		}
		now = w.now().UTC()
		defer w.releasePreparationProbe(ctx, repository)
	}
	if w.builderObservation != nil && now.Before(w.builderObservation.ValidUntil) && w.builderObservation.Status == "blocked" {
		return blockedCondition(builderProbe, w.builderObservation, true)
	}
	if w.builderObservation == nil || !now.Before(w.builderObservation.ValidUntil) {
		probe, cancel := context.WithTimeout(ctx, 10*time.Second)
		started := time.Now()
		err := w.preflight(probe)
		cancel()
		previous := w.builderObservation
		w.builderObservation = w.dependencyCondition(err, probePreflight, now, time.Since(started))
		w.observeDependency(ctx, builderProbe, previous, w.builderObservation)
		w.recordObservations(ctx, nil, w.builderObservation, nil)
		if err != nil {
			return blockedCondition(builderProbe, w.builderObservation, false)
		}
	}
	source, ok := w.builder.(MaterializerProbe)
	if !ok {
		return nil
	}
	if w.materializerObservation == nil {
		if repo, ok := w.repository.(interface {
			WorkerState(context.Context) (WorkerState, error)
		}); ok {
			read, cancel := context.WithTimeout(ctx, 2*time.Second)
			stored, err := repo.WorkerState(read)
			cancel()
			if err == nil && stored.Materializer != nil && stored.Materializer.Identity == w.configurationFingerprint && stored.Materializer.Code == "artifact_storage_full" {
				// Rehydrate the stop fence, but construct the visible reason from
				// the known stop code rather than from a previous writer's text.
				prior := *stored.Materializer
				prior.Class, prior.Code, prior.Message = dependencyReason(probeArtifact, &ClassifiedError{
					Class: FailureConfiguration, Code: "artifact_storage_full",
				})
				w.materializerObservation = &prior
				logDependencyCondition(ctx, slog.LevelWarn, w.id, materializerProbe, "blocked", &prior, true)
			}
		}
	}
	previous := w.materializerObservation
	if w.materializerObservation != nil && w.materializerObservation.Code == "artifact_storage_full" {
		receipt, _ := ctx.Value(materializerRetryKey{}).(*RetryReceipt)
		if receipt == nil || !receipt.CreatedAt.After(w.materializerObservation.ObservedAt) {
			return blockedCondition(materializerProbe, w.materializerObservation, true)
		}
		// Storage failures do not automatically resume after a TTL or restart.
		// A new explicit Retry authorizes a fresh write/load verification.
		w.materializerObservation = nil
	}
	if w.materializerObservation != nil && now.Before(w.materializerObservation.ValidUntil) {
		if w.materializerObservation.Status == "ready" {
			return nil
		}
		return blockedCondition(materializerProbe, w.materializerObservation, true)
	}
	requireWrite := w.materializerObservation == nil || w.materializerObservation.Status != "ready" || now.Sub(w.materializerWriteVerifiedAt) > 5*time.Minute
	probe, cancel := context.WithTimeout(ctx, 30*time.Second)
	step := probeCanary
	started := time.Now()
	verified, err := source.CheckMaterializer(context.WithValue(probe, materializerStepKey{}, &step), w.materializerImage, requireWrite)
	cancel()
	w.materializerObservation = w.dependencyCondition(err, step, now, time.Since(started))
	w.observeDependency(ctx, materializerProbe, previous, w.materializerObservation)
	if err == nil {
		w.materializerImage = verified
		if requireWrite {
			w.materializerWriteVerifiedAt = now
		}
	}
	w.recordObservations(ctx, nil, nil, w.materializerObservation)
	if requireWrite {
		_, w.canarySweepPending = source.(canaryAliasSweeper)
	}
	if err != nil {
		return blockedCondition(materializerProbe, w.materializerObservation, false)
	}
	return nil
}

func (w *Worker) releasePreparationProbe(ctx context.Context, repository preparationProbeLeaseRepository) {
	cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	_ = repository.ReleasePreparationProbe(cleanup, w.id)
}

// A side turn owns the whole sweep. No artifact has been claimed in this
// turn, and a busy probe cannot make maintenance wait on the readiness path.
func (w *Worker) sweepCanarySideTurn(ctx context.Context) bool {
	sweeper, ok := w.builder.(canaryAliasSweeper)
	repository, leased := w.repository.(preparationProbeLeaseRepository)
	if !ok || !leased || !w.observationMu.TryLock() {
		return false
	}
	defer w.observationMu.Unlock()
	if !w.canarySweepPending {
		return false
	}
	sweep, cancel := context.WithTimeout(ctx, canarySweepBudget)
	defer cancel()
	acquired, err := repository.AcquirePreparationProbe(sweep, w.id, preparationProbeLease)
	if err != nil || !acquired {
		return false
	}
	defer w.releasePreparationProbe(ctx, repository)
	w.canarySweepPending = false
	started := time.Now()
	removed, err := sweeper.sweepLocalCanaryAliases(sweep)
	duration := time.Since(started).Milliseconds()
	if err != nil {
		code := "cleanup_unconfirmed"
		if errors.Is(sweep.Err(), context.DeadlineExceeded) {
			code = "cleanup_deadline_exceeded"
		}
		slog.InfoContext(ctx, "Canary alias sweep could not confirm cleanup", "event", "local_canary_sweep",
			"outcome", "unconfirmed", "reason_code", code, "removed", removed, "duration_ms", duration)
	} else if removed != 0 {
		slog.InfoContext(ctx, "Canary alias sweep removed owned aliases", "event", "local_canary_sweep",
			"outcome", "removed", "removed", removed, "duration_ms", duration)
	}
	return true
}

func (w *Worker) condition(err error, now time.Time, validity time.Duration) *WorkerCondition {
	out := &WorkerCondition{Identity: w.configurationFingerprint, Status: "ready", ObservedAt: now, ValidUntil: now.Add(validity)}
	if err != nil {
		f := classifyFailure(err, "dependency_check", Artifact{})
		out.Status = "blocked"
		out.Code = f.Code
		out.Class = f.Class
		out.Message = f.Message
	}
	return out
}
func (w *Worker) recordObservations(ctx context.Context, metadata, builder, materializer *WorkerCondition) {
	repo, ok := w.repository.(WorkerControlRepository)
	if !ok {
		return
	}
	now := w.now().UTC()
	err := repo.RecordWorkerState(ctx, WorkerState{ID: WorkerStateID, InstanceID: w.id, ConfigurationFingerprint: w.configurationFingerprint, Status: "ready", HeartbeatAt: now, UpdatedAt: now, Metadata: metadata, Builder: builder, Materializer: materializer})
	// Worker conditions have a separate observer fence. Another live observer
	// cannot revoke this worker's independently fenced artifact claim.
	if err != nil && !errors.Is(err, ErrWorkerOwnership) {
		slog.LogAttrs(ctx, slog.LevelWarn, "Worker condition observation could not be recorded",
			diagnostics.ErrorAttrs(err)...)
	}
}
