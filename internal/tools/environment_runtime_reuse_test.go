package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
	"github.com/koltsovdev/pandbox/internal/environment"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type runtimeReuseBuilder struct {
	ArtifactBuilder
	identity             string
	engine               string
	probeErr, inspectErr error
	inspected            artifact.LocalImage
	probes, inspections  int
	probe                func() (string, error)
	onProbe              func(context.Context, context.Context)
	onInspect            func(context.Context)
}

func (b *runtimeReuseBuilder) workspaceRuntimeIdentity(parent, ctx context.Context, request workspaceRuntimeRequest) (workspaceRuntimeObservation, error) {
	b.probes++
	key := workspaceRuntimeKey{b.engine, request.platform, request.base}
	return cachedWorkspaceRuntimeIdentity(parent, ctx, key, request.now, func() (string, error) {
		if b.onProbe != nil {
			b.onProbe(parent, ctx)
		}
		if b.probe != nil {
			return b.probe()
		}
		if b.probeErr != nil {
			return "", b.probeErr
		}
		return b.identity, nil
	})
}

func (b *runtimeReuseBuilder) InspectLocalImage(ctx context.Context, image artifact.LocalImage) error {
	if b.onInspect != nil {
		b.onInspect(ctx)
	}
	b.inspections++
	b.inspected = image
	return b.inspectErr
}

func (s *candidateWorkerStore) MarkEnvironmentRetryScheduledCAS(context.Context, string, int64, int64, string, time.Time) (bool, error) {
	return true, nil
}

type runtimeReuseFixture struct {
	*candidateWorkerStore
	*Worker
	builder  *runtimeReuseBuilder
	catalogs map[string]ComponentCatalog
}

func newRuntimeReuseFixture(t *testing.T, withService bool) runtimeReuseFixture {
	t.Helper()
	return newRuntimeReuseFixtureOnEngine(t, withService, sha256Hex([]byte(t.TempDir())))
}

func newRuntimeReuseFixtureOnEngine(t *testing.T, withService bool, engine string) runtimeReuseFixture {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Millisecond)
	definition := environment.Definition{Tools: []environment.ToolChoice{{ID: "go", Selector: environment.Selector{Kind: environment.SelectLatest}}}}
	queue := &profileArtifactQueue{artifacts: make(map[string]Artifact)}
	profile := environment.Profile{ID: "runtime-reuse", Active: true, Revision: 1, Definition: definition, Status: "preparing"}
	store := &candidateWorkerStore{profileWorkerStore: profileWorkerStore{profile: profile, queue: queue}}
	builder := &runtimeReuseBuilder{identity: "same-runtime", engine: engine}
	serviceImages := &reuseServiceImages{}
	worker := &Worker{id: t.TempDir(), repository: queue, builder: builder, config: WorkerConfig{Service: ServiceConfig{BaseImage: "sha256:previous", Platform: "linux/amd64"}, Mise: fixedMiseInput{}, EnvironmentProbe: store.confirmProbe, ServiceImages: serviceImages, MaxQueued: 8}, now: func() time.Time { return now }}
	catalogs := map[string]ComponentCatalog{
		"tools:go": testComponentCatalog("core:go", "1.27.2", []MiseVersion{{Version: "1.27.2"}}, now),
	}
	if withService {
		store.profile.Definition.Services = []environment.ServiceChoice{{ID: "mongo", Selector: environment.Selector{Kind: environment.SelectLatest}, MongoMode: "standalone"}}
		catalogs["services:mongo"] = reuseServiceCatalog("8.0.1", now.Add(10*time.Minute))
	}
	f := runtimeReuseFixture{store, worker, builder, catalogs}
	if err := f.reconcile(t.Context()); err != nil || store.profile.Desired == nil {
		t.Fatalf("initial resolution: %+v %v", store.profile, err)
	}
	key := store.profile.Desired.WorkspaceBuildKey
	ready := readyWorkspaceArtifact(t, queue.artifacts[key])
	ready.Generation = 2
	ready.LocalImage.EngineID = engine
	evidence, err := ParseArtifactEvidence(ready.Evidence)
	if err != nil {
		t.Fatal(err)
	}
	evidence.LocalImage = ready.LocalImage
	encoded, err := json.Marshal(evidence)
	if err != nil {
		t.Fatal(err)
	}
	ready.Evidence = string(encoded)
	queue.artifacts[key] = ready
	if err := f.reconcile(t.Context()); err != nil || store.publications != 1 || !store.profile.ReadyForCreate(now) {
		t.Fatalf("initial publication: %+v %v", store.profile, err)
	}
	f.config.Service.BaseImage = "sha256:current"
	return f
}

func (f runtimeReuseFixture) reconcile(ctx context.Context) error {
	return f.reconcileEnvironmentProfile(ctx, f.candidateWorkerStore, f.profile, f.catalogs)
}

type runtimePreparationPool struct {
	*profileArtifactQueue
	busy     bool
	requests int
	releases int
	stages   []string
}

func (*runtimePreparationPool) ObservePreparationCapacity(context.Context) error { return nil }

func (p *runtimePreparationPool) AcquirePreparationSlot(_ context.Context, worker string, _ time.Duration) (PreparationSlot, bool, error) {
	p.requests++
	if p.busy {
		return PreparationSlot{}, false, nil
	}
	p.busy = true
	return PreparationSlot{OperationID: "profile-slot", WorkerID: worker}, true, nil
}

func (p *runtimePreparationPool) UpdatePreparationSlot(_ context.Context, slot PreparationSlot) error {
	if !p.busy || slot.OperationID != "profile-slot" {
		return ErrWorkerOwnership
	}
	p.stages = append(p.stages, slot.Stage)
	return nil
}

func (p *runtimePreparationPool) ReleasePreparationSlot(context.Context, PreparationSlot) error {
	p.busy = false
	p.releases++
	return nil
}

func TestWorkspaceRuntimeReuseWaitsForPreparationSlot(t *testing.T) {
	for _, fallback := range []bool{false, true} {
		t.Run(map[bool]string{false: "reuse", true: "fallback"}[fallback], func(t *testing.T) {
			f := newRuntimeReuseFixture(t, false)
			pool := &runtimePreparationPool{profileArtifactQueue: f.queue, busy: true}
			f.repository = pool
			oldBase, newBase := f.profile.Ready.BaseImage, f.config.Service.BaseImage
			refreshMetadata := func() {
				catalog := f.catalogs["tools:go"]
				catalog.Latest.ValidUntil = catalog.Latest.ValidUntil.Add(time.Minute)
				if err := f.reconcile(t.Context()); err != nil || !f.profile.Ready.ValidUntil.Equal(catalog.Latest.ValidUntil) {
					t.Fatalf("metadata refresh while slot occupied: ready=%v err=%v", f.profile.Ready.ValidUntil, err)
				}
			}
			f.config.Service.BaseImage = oldBase
			refreshMetadata()
			if pool.requests != 0 {
				t.Fatal("same-base metadata refresh requested a slot")
			}
			f.config.Service.BaseImage = newBase
			if fallback {
				f.builder.identity = "changed-runtime"
			}
			var log bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&log, nil)))
			t.Cleanup(func() { slog.SetDefault(previous) })
			f.builder.probes = 0
			exports := 0
			f.builder.onProbe = func(parent, _ context.Context) {
				exports++
				slot, _ := parent.Value(preparationSlotKey{}).(*PreparationSlot)
				if slot == nil || slot.OperationID != "profile-slot" || slot.WorkerID != f.id || !pool.busy {
					t.Error("runtime export started without its own reservation")
				}
			}
			reconcile := func() {
				t.Helper()
				if err := f.reconcile(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			const decisionEvent = `"event":"workspace_runtime_reuse"`
			for range 3 {
				reconcile()
			}
			if f.builder.probes != 0 || exports != 0 || strings.Contains(log.String(), decisionEvent) || len(f.queue.artifacts) != 1 {
				t.Fatalf("reconciles waiting for capacity: Engine calls=%d exports=%d log=%s", f.builder.probes, exports, log.String())
			}
			pool.busy = false
			reconcile()
			if pool.requests != 4 || pool.releases != 1 || f.builder.probes != 1 || exports != 1 || strings.Count(log.String(), decisionEvent) != 1 {
				t.Fatalf("one decision after admission: acquire=%d release=%d Engine calls=%d exports=%d log=%s", pool.requests, pool.releases, f.builder.probes, exports, log.String())
			}
			if fallback {
				if f.profile.Desired.BaseImage != newBase || len(f.queue.artifacts) != 2 || f.profile.Desired.PreparationFence != f.profile.Work.Fence || f.profile.Desired.PreparationOwner != f.id || strings.Join(pool.stages, ",") != "runtime_identity,freezing_inputs" {
					t.Fatalf("fallback did not queue the new base through the same reservation: desired=%+v stages=%v", f.profile.Desired, pool.stages)
				}
				return
			}
			pool.busy = true
			refreshMetadata()
			if f.profile.Desired.BaseImage != oldBase || pool.requests != 4 || f.builder.probes != 1 || exports != 1 || strings.Count(log.String(), decisionEvent) != 1 {
				t.Fatal("confirmed presence did not reuse the old image while the slot was occupied")
			}
		})
	}
}

func TestProfileCrossBaseRuntimeReuse(t *testing.T) {
	inspectMissing := &ClassifiedError{Code: "artifact_image_missing", Stage: "local_image_verification"}
	for _, tc := range []struct {
		name      string
		edit      func(runtimeReuseFixture)
		rebuild   bool
		repoError bool
	}{
		{name: "equivalent completed release"},
		{name: "new runtime", edit: func(f runtimeReuseFixture) { f.builder.identity = "new-runtime" }, rebuild: true},
		{name: "new runtime with unreachable old image", edit: func(f runtimeReuseFixture) {
			f.builder.identity, f.builder.inspectErr = "new-runtime", context.DeadlineExceeded
		}, rebuild: true},
		{name: "legacy desired and ready", edit: func(f runtimeReuseFixture) {
			f.profile.Desired.RuntimeIdentity, f.profile.Ready.RuntimeIdentity = "", ""
		}, rebuild: true},
		{name: "missing image", edit: func(f runtimeReuseFixture) { f.builder.inspectErr = inspectMissing }, rebuild: true},
		{name: "missing image during runtime export outage", edit: func(f runtimeReuseFixture) {
			f.builder.inspectErr, f.builder.probeErr = inspectMissing, context.DeadlineExceeded
		}, rebuild: true},
		{name: "missing record", edit: func(f runtimeReuseFixture) { delete(f.queue.artifacts, f.profile.Desired.WorkspaceBuildKey) }, rebuild: true},
		{name: "pending definition", edit: func(f runtimeReuseFixture) { pending := f.profile.Definition; f.profile.PendingDefinition = &pending }, rebuild: true},
		{name: "retry", edit: func(f runtimeReuseFixture) { f.profile.RetryRequested = true }, rebuild: true},
		{name: "transient image inspect", edit: func(f runtimeReuseFixture) { f.builder.inspectErr = context.DeadlineExceeded }},
		{name: "transient artifact read", edit: func(f runtimeReuseFixture) { f.artifactErr = errors.New("database unavailable") }, repoError: true},
		{name: "transient runtime export", edit: func(f runtimeReuseFixture) { f.builder.probeErr = context.DeadlineExceeded }},
		{name: "unmeasurable export", edit: func(f runtimeReuseFixture) { f.builder.probeErr = errWorkspaceRuntimeUnmeasurable }, rebuild: true},
		{name: "unsupported driver", edit: func(f runtimeReuseFixture) {
			f.builder.probeErr = &ClassifiedError{Code: "buildx_driver_unsupported", Stage: "builder_preflight"}
		}, rebuild: true},
		{name: "no probe interface", edit: func(f runtimeReuseFixture) {
			f.Worker.builder = struct{ ArtifactBuilder }{f.builder}
		}, rebuild: true},
		{name: "changed tool during runtime export outage", edit: func(f runtimeReuseFixture) {
			f.builder.identity, f.builder.probeErr = "", context.DeadlineExceeded
			f.catalogs["tools:go"] = testComponentCatalog("core:go", "1.28.0", []MiseVersion{{Version: "1.28.0"}}, f.now())
		}, rebuild: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRuntimeReuseFixture(t, false)
			if tc.edit != nil {
				tc.edit(f)
			}
			before, _ := bson.Marshal(f.profile)
			ready := *f.profile.Ready
			count := len(f.queue.artifacts)
			err := f.reconcile(t.Context())
			if tc.rebuild {
				if err != nil || f.profile.Desired.BaseImage != f.config.Service.BaseImage || f.profile.Desired.WorkspaceBuildKey == ready.WorkspaceBuildKey || len(f.queue.artifacts) != count+1 {
					t.Fatalf("current base build not queued: %+v %v", f.profile.Desired, err)
				}
				if f.profile.Ready.ReleaseID() != ready.ReleaseID() {
					t.Fatal("previous Ready changed during resolution")
				}
				return
			}
			after, _ := bson.Marshal(f.profile)
			if !bytes.Equal(before, after) || len(f.queue.artifacts) != count || f.publications != 1 || (err != nil) != tc.repoError {
				t.Fatalf("unnecessary profile write or build: %+v %v", f.profile, err)
			}
			f.builder.inspectErr, f.builder.probeErr, f.artifactErr = nil, nil, nil
			later := f.now().Add(workspaceRuntimeRetryDelay)
			f.now = func() time.Time { return later }
			if err := f.reconcile(t.Context()); err != nil || f.builder.inspected != ready.LocalImage || f.publications != 1 {
				t.Fatalf("exact local Ready not reused on next pass: %+v %v", f.builder.inspected, err)
			}
		})
	}
	for _, edit := range []string{"unverified", "wrong generation", "queued", "failed", "evicted"} {
		t.Run(edit, func(t *testing.T) {
			f := newRuntimeReuseFixture(t, false)
			key := f.profile.Desired.WorkspaceBuildKey
			broken := f.queue.artifacts[key]
			switch edit {
			case "unverified":
				broken.Evidence = ""
			case "wrong generation":
				broken.Generation++
			case "queued":
				broken.Status = ArtifactQueued
			case "failed":
				broken.Status = ArtifactFailed
			case "evicted":
				broken.Status = ArtifactFailed
				broken.Eviction = &ArtifactEviction{Generation: broken.Generation, Phase: EvictionEvicted}
			}
			f.queue.artifacts[key] = broken
			if err := f.reconcile(t.Context()); err != nil || f.profile.Desired.BaseImage != f.config.Service.BaseImage || len(f.queue.artifacts) != 2 || f.publications != 1 {
				t.Fatalf("unusable Ready was reused: %+v %v", f.profile, err)
			}
		})
	}
}

func TestWorkspaceReuseRefreshesPresenceAfterExpiryOrReport(t *testing.T) {
	for _, condition := range []string{"expiry", "unavailable report"} {
		t.Run(condition, func(t *testing.T) {
			f := newRuntimeReuseFixture(t, false)
			now := f.now()
			f.now = func() time.Time { return now }
			f.builder.probes, f.builder.inspections = 0, 0
			for range 5 {
				if err := f.reconcile(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if f.builder.probes != 1 || f.builder.inspections != 1 || f.publications != 1 {
				t.Fatalf("steady-state reuse repeated Engine checks: probes=%d inspections=%d publications=%d", f.builder.probes, f.builder.inspections, f.publications)
			}
			if condition == "expiry" {
				now = now.Add(workspacePresenceLifetime)
			} else {
				ref := f.profile.Ready.WorkspaceBuildKey
				old := f.queue.artifacts[ref]
				old.VerificationRequested = true
				old.VerificationRevision++
				f.queue.artifacts[ref] = old
			}
			f.builder.inspectErr = &ClassifiedError{Code: "artifact_image_missing", Stage: "local_image_verification"}
			if err := f.reconcile(t.Context()); err != nil || f.builder.inspections != 2 || f.profile.Desired.BaseImage != f.config.Service.BaseImage {
				t.Fatalf("missing image did not trigger a new resolution: inspections=%d desired=%+v err=%v", f.builder.inspections, f.profile.Desired, err)
			}
		})
	}
}

func TestWorkspaceRuntimeFailureLimitQueuesCurrentBase(t *testing.T) {
	for _, failure := range []string{"probe timeout", "old image inspection"} {
		t.Run(failure, func(t *testing.T) {
			f := newRuntimeReuseFixture(t, false)
			clock := f.now()
			f.now = func() time.Time { return clock }
			oldReady, _ := bson.Marshal(f.profile.Ready)
			var log bytes.Buffer
			previousLogger := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&log, nil)))
			t.Cleanup(func() { slog.SetDefault(previousLogger) })
			solves := 0
			const cliOutput = "raw CLI response"
			f.builder.probe = func() (string, error) {
				solves++
				if failure == "probe timeout" {
					return "", fmt.Errorf("%s: %w", cliOutput, context.DeadlineExceeded)
				}
				return f.builder.identity, nil
			}
			reason := "runtime_probe_timeout"
			if failure == "old image inspection" {
				f.builder.inspectErr = fmt.Errorf("%s: %w", cliOutput, context.DeadlineExceeded)
				reason = "runtime_old_image_inspect_failed"
			}
			f.builder.probes, f.builder.inspections = 0, 0
			for attempt := 1; attempt < 3; attempt++ {
				if err := f.reconcile(t.Context()); err != nil || len(f.queue.artifacts) != 1 {
					t.Fatalf("attempt %d did not defer reuse: artifacts=%d err=%v", attempt, len(f.queue.artifacts), err)
				}
				if err := f.reconcile(t.Context()); err != nil || f.builder.inspections != attempt {
					t.Fatalf("cache hit repeated inspection: inspections=%d err=%v", f.builder.inspections, err)
				}
				clock = clock.Add(workspaceRuntimeRetryDelay)
			}
			if err := f.reconcile(t.Context()); err != nil || len(f.queue.artifacts) != 2 || f.profile.Desired.BaseImage != f.config.Service.BaseImage {
				t.Fatalf("three failed attempts did not queue the current base: base=%s artifacts=%d err=%v", f.profile.Desired.BaseImage, len(f.queue.artifacts), err)
			}
			wantSolves, wantInspections := 3, 2
			if failure == "old image inspection" {
				wantSolves, wantInspections = 1, 3
			}
			if solves != wantSolves || f.builder.probes != 5 || f.builder.inspections != wantInspections {
				t.Fatalf("fallback repeated the probe or inspection: solves=%d calls=%d inspections=%d", solves, f.builder.probes, f.builder.inspections)
			}
			ready, _ := bson.Marshal(f.profile.Ready)
			var wantIdentity string
			if failure == "old image inspection" {
				wantIdentity = f.builder.identity
			}
			if !bytes.Equal(oldReady, ready) || f.profile.Desired.RuntimeIdentity != wantIdentity || f.publications != 1 {
				t.Fatalf("fallback changed Ready or saved the wrong identity: %q", f.profile.Desired.RuntimeIdentity)
			}
			if err := f.reconcile(t.Context()); err != nil || len(f.queue.artifacts) != 2 || f.builder.probes != 5 {
				t.Fatalf("subsequent pass repeated the build or probe: artifacts=%d calls=%d err=%v", len(f.queue.artifacts), f.builder.probes, err)
			}
			if bytes.Contains(log.Bytes(), []byte(cliOutput)) {
				t.Fatal("reuse decision logged raw command output")
			}
			decisions := 0
			for _, line := range bytes.Split(bytes.TrimSpace(log.Bytes()), []byte("\n")) {
				var entry map[string]any
				if err := json.Unmarshal(line, &entry); err != nil {
					t.Fatal(err)
				}
				if entry["event"] != "workspace_runtime_reuse" {
					continue
				}
				decisions++
				outcome := "deferred"
				if decisions == 3 {
					outcome = "fallback"
				}
				if entry["outcome"] != outcome || entry["reason_code"] != reason || entry["attempts"] != float64(decisions) ||
					entry["base"] != f.config.Service.BaseImage || entry["engine"] != f.builder.engine || entry["platform"] != f.config.Service.Platform ||
					entry["artifact_key"] != f.profile.Ready.WorkspaceBuildKey {
					t.Fatalf("wrong reuse decision log: %s", line)
				}
			}
			if decisions != 3 {
				t.Fatalf("wanted one decision log per completed attempt, got %d", decisions)
			}
			newKey := f.profile.Desired.WorkspaceBuildKey
			f.queue.artifacts[newKey] = readyWorkspaceArtifact(t, f.queue.artifacts[newKey])
			if err := f.reconcile(t.Context()); err != nil || f.publications != 2 || f.profile.Ready.WorkspaceBuildKey != newKey {
				t.Fatalf("current base did not publish through normal Ready verification: publications=%d err=%v", f.publications, err)
			}
		})
	}
}

func TestWorkspaceRuntimeInspectBudgetIsPerArtifact(t *testing.T) {
	broken := newRuntimeReuseFixture(t, false)
	healthy := newRuntimeReuseFixtureOnEngine(t, false, broken.builder.engine)
	broken.builder.inspectErr = context.DeadlineExceeded
	clock := broken.now()
	broken.now = func() time.Time { return clock }
	healthy.now = broken.now

	// Keep the build key and the image unchanged while replacing the Ready
	// generation. The other generation must have its own inspection budget.
	key := healthy.profile.Ready.WorkspaceBuildKey
	a := healthy.queue.artifacts[key]
	a.Generation++
	healthy.queue.artifacts[key] = a
	healthy.profile.Ready.ArtifactGeneration = a.Generation
	healthy.builder.inspections = 0
	for range workspaceRuntimeAttemptLimit {
		if err := broken.reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := healthy.reconcile(t.Context()); err != nil || len(healthy.queue.artifacts) != 1 {
			t.Fatalf("healthy generation on the same base was sent to fallback: artifacts=%d err=%v", len(healthy.queue.artifacts), err)
		}
		clock = clock.Add(workspaceRuntimeRetryDelay)
	}
	if len(broken.queue.artifacts) != 2 || healthy.builder.inspections != workspaceRuntimeAttemptLimit {
		t.Fatalf("healthy generation inherited the other image's budget: artifacts=%d healthy inspections=%d", len(broken.queue.artifacts), healthy.builder.inspections)
	}
}

func TestWorkspaceRuntimeIdentityRecoversForNewProfilesAndReuse(t *testing.T) {
	broken := newRuntimeReuseFixture(t, false)
	clock := broken.now()
	broken.now = func() time.Time { return clock }
	broken.builder.probeErr = context.DeadlineExceeded
	for attempt := 1; attempt <= workspaceRuntimeAttemptLimit; attempt++ {
		if err := broken.reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		if attempt < workspaceRuntimeAttemptLimit {
			clock = clock.Add(workspaceRuntimeRetryDelay)
		}
	}
	if len(broken.queue.artifacts) != 2 || broken.profile.Desired.RuntimeIdentity != "" {
		t.Fatal("persistent Engine failure did not permit normal preparation")
	}

	newProfile := func() runtimeReuseFixture {
		f := newRuntimeReuseFixture(t, false)
		f.profile.Desired, f.profile.Ready = nil, nil
		f.queue.artifacts = make(map[string]Artifact)
		f.builder.engine = broken.builder.engine
		f.now = broken.now
		return f
	}
	clock = clock.Add(workspaceRuntimeRetryDelay)
	early := newProfile()
	if err := early.reconcile(t.Context()); err != nil || len(early.queue.artifacts) != 1 || early.profile.Desired.RuntimeIdentity != "" {
		t.Fatalf("cooldown did not allow an ordinary build: %+v %v", early.profile.Desired, err)
	}
	clock = clock.Add(workspaceRuntimeFallbackDelay - workspaceRuntimeRetryDelay)
	fresh := newProfile()
	if err := fresh.reconcile(t.Context()); err != nil || len(fresh.queue.artifacts) != 1 || fresh.profile.Desired.RuntimeIdentity != fresh.builder.identity {
		t.Fatalf("new profile did not capture the recovered identity: %+v %v", fresh.profile.Desired, err)
	}
	reuse := newRuntimeReuseFixture(t, false)
	reuse.builder.engine = broken.builder.engine
	reuse.now = broken.now
	if err := reuse.reconcile(t.Context()); err != nil || len(reuse.queue.artifacts) != 1 || reuse.profile.Desired.BaseImage != "sha256:previous" {
		t.Fatalf("reuse did not resume after recovery: %+v %v", reuse.profile.Desired, err)
	}
}

func TestWorkspaceRuntimeObservationLeavesTimeToSaveFrozenInput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRuntimeReuseFixture(t, false)
		f.profile.Desired, f.profile.Ready = nil, nil
		f.queue.artifacts = make(map[string]Artifact)
		ctx, cancel := context.WithTimeout(t.Context(), workspaceRuntimeProbeTimeout+workspaceRuntimeSaveReserve+5*time.Second)
		defer cancel()
		called := false
		f.builder.onProbe = func(parent, observation context.Context) {
			called = true
			outer, outerOK := parent.Deadline()
			deadline, ok := observation.Deadline()
			if !outerOK || !ok || outer.Sub(deadline) < workspaceRuntimeSaveReserve || time.Until(deadline) > workspaceRuntimeProbeTimeout {
				t.Fatalf("optional observation did not leave a save reserve: parent=%v observation=%v", outer, deadline)
			}
			<-observation.Done()
			if !errors.Is(observation.Err(), context.DeadlineExceeded) || parent.Err() != nil {
				t.Fatalf("deadline must expire only the observation: observation=%v parent=%v", observation.Err(), parent.Err())
			}
		}
		f.builder.probeErr = context.DeadlineExceeded
		if err := f.reconcile(ctx); err != nil || !called || ctx.Err() != nil || f.profile.Desired == nil ||
			len(f.profile.Desired.FrozenInput) == 0 || len(f.queue.artifacts) != 1 {
			t.Fatalf("optional timeout lost frozen inputs: observation=%t desired=%+v err=%v", called, f.profile.Desired, err)
		}
	})
}

func TestWorkspaceRuntimeInspectSharesObservationDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRuntimeReuseFixture(t, false)
		var probeDeadline time.Time
		f.builder.onProbe = func(_, ctx context.Context) {
			probeDeadline, _ = ctx.Deadline()
			time.Sleep(workspaceRuntimeProbeTimeout - 5*time.Second)
		}
		f.builder.onInspect = func(ctx context.Context) {
			if deadline, ok := ctx.Deadline(); probeDeadline.IsZero() || !ok || !deadline.Equal(probeDeadline) {
				t.Fatalf("inspection exceeded observation deadline: probe=%v inspect=%v", probeDeadline, deadline)
			}
		}
		before := f.builder.inspections
		if err := f.reconcile(t.Context()); err != nil || f.builder.inspections != before+1 {
			t.Fatalf("expected one inspection within the shared deadline, got %d: %v", f.builder.inspections-before, err)
		}
	})
}

func TestWorkspaceRuntimePreKeyFailures(t *testing.T) {
	for _, tc := range []struct {
		name, command, reason string
		immutable             bool
		deferred              bool
	}{
		{"mutable base", "exit 99", "runtime_base_not_immutable", false, false},
		{"engine unavailable", "exit 1", workspaceRuntimeEngineUnavailable, true, true},
		{"foreign platform", "printf '%s' '{\"ID\":\"engine\",\"OSType\":\"linux\",\"Architecture\":\"arm64\"}'", "runtime_platform_not_native", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRuntimeReuseFixture(t, false)
			dir := t.TempDir()
			docker, calls := filepath.Join(dir, "docker"), filepath.Join(dir, "calls")
			t.Setenv("WORKSPACE_RUNTIME_TEST_CALLS", calls)
			script := "#!/bin/sh\nprintf '%s\\n' \"$1\" >> \"$WORKSPACE_RUNTIME_TEST_CALLS\"\n" + tc.command + "\n"
			if err := os.WriteFile(docker, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			f.Worker.builder = BuildxBuilder{DockerBinary: docker}
			if tc.immutable {
				f.config.Service.BaseImage = "sha256:" + strings.Repeat("a", 64)
			}
			if got, err := f.workspaceRuntimeIdentity(t.Context(), workspacePresenceKey{}); got.reason != tc.reason || got.outcome != "fallback" || got.attempts != 0 || err != nil {
				t.Fatalf("pre-key failure did not give an immediate fallback: %+v %v", got, err)
			}
			old := f.profile.Ready.ReleaseID()
			previous := f.profile.Desired.BaseImage
			wantBase, wantArtifacts := f.config.Service.BaseImage, 2
			if tc.deferred {
				wantBase, wantArtifacts = previous, 1
			}
			if err := f.reconcile(t.Context()); err != nil || f.profile.Desired.BaseImage != wantBase || len(f.queue.artifacts) != wantArtifacts || f.profile.Ready.ReleaseID() != old {
				t.Fatalf("unexpected pre-key outcome: base=%s artifacts=%d err=%v", f.profile.Desired.BaseImage, len(f.queue.artifacts), err)
			}
			body, err := os.ReadFile(calls)
			if tc.immutable && (err != nil || string(body) != "info\ninfo\n") || !tc.immutable && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unexpected Docker calls: %q %v", body, err)
			}
		})
	}
}

func TestWorkspaceRuntimeEngineFailuresAreSharedByEligibleProfiles(t *testing.T) {
	for _, persistent := range []bool{false, true} {
		t.Run(fmt.Sprintf("persistent=%t", persistent), func(t *testing.T) {
			first := newRuntimeReuseFixture(t, false)
			second := newRuntimeReuseFixtureOnEngine(t, false, first.builder.engine)
			second.profile.ID = "another-profile"
			second.Worker.id = first.Worker.id
			clock := first.now()
			first.now = func() time.Time { return clock }
			second.now = first.now
			base := "sha256:" + strings.Repeat("a", 64)
			key := workspaceRuntimeKey{first.builder.engine, "linux/amd64", base}
			_, err := cachedWorkspaceRuntimeIdentity(t.Context(), t.Context(), key, first.now, func() (string, error) { return first.builder.identity, nil })
			if err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			t.Setenv("WORKSPACE_RUNTIME_TEST_STATE", dir)
			t.Setenv("WORKSPACE_RUNTIME_TEST_ENGINE", first.builder.engine)
			docker := filepath.Join(dir, "docker")
			script := `#!/bin/sh
state=$WORKSPACE_RUNTIME_TEST_STATE
case "$1" in
  info)
    echo info >> "$state/calls"
    test -e "$state/recovered" || exit 1
    printf '{"ID":"%s","OSType":"linux","Architecture":"amd64"}' "$WORKSPACE_RUNTIME_TEST_ENGINE" ;;
  image)
    printf '{"Id":"%s","Os":"linux","Architecture":"amd64"}' "$5" ;;
  *) exit 99 ;;
esac
`
			if err := os.WriteFile(docker, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			profiles := []runtimeReuseFixture{first, second}
			for _, f := range profiles {
				f.Worker.builder = BuildxBuilder{DockerBinary: docker}
				f.config.Service.BaseImage = base
			}
			assertPass := func(wantArtifacts, wantCalls int) {
				t.Helper()
				for _, f := range profiles {
					if err := f.reconcile(t.Context()); err != nil || len(f.queue.artifacts) != wantArtifacts || f.publications != 1 {
						t.Fatalf("profile %s: artifacts=%d publications=%d err=%v", f.profile.ID, len(f.queue.artifacts), f.publications, err)
					}
				}
				calls, err := os.ReadFile(filepath.Join(dir, "calls"))
				if err != nil || string(calls) != strings.Repeat("info\n", wantCalls) {
					t.Fatalf("want %d Engine calls, got %q: %v", wantCalls, calls, err)
				}
			}
			assertPass(1, 1)
			assertPass(1, 1)
			clock = clock.Add(workspaceRuntimeRetryDelay)
			assertPass(1, 2)
			clock = clock.Add(workspaceRuntimeRetryDelay)
			if persistent {
				assertPass(2, 3)
				return
			}
			if err := os.WriteFile(filepath.Join(dir, "recovered"), nil, 0600); err != nil {
				t.Fatal(err)
			}
			assertPass(1, 4) // A live lookup and the old image's Engine check.
			if first.profile.Desired.BaseImage == base || first.profile.Desired.RuntimeIdentity != first.builder.identity {
				t.Fatal("recovered Engine did not reuse the verified release")
			}
		})
	}
}

type reuseServiceImages struct{ versions []string }

func (s *reuseServiceImages) Materialize(_ context.Context, service environment.Service, _ string) error {
	s.versions = append(s.versions, service.Version)
	return nil
}

func reuseServiceCatalog(version string, until time.Time) ComponentCatalog {
	release := ComponentRelease{Version: version, IndexDigest: "sha256:index-" + version, PlatformDigest: "sha256:platform-" + version}
	return ComponentCatalog{Latest: &ComponentLatest{Release: release, ObservedAt: until.Add(-time.Hour), ValidUntil: until}}
}

func TestProfileRuntimeReuseRefreshesServiceLatest(t *testing.T) {
	f := newRuntimeReuseFixture(t, true)
	before := *f.profile.Ready
	f.now = func() time.Time { return before.ValidUntil.Add(time.Minute) }
	verify := f.config.ServiceImages.(*reuseServiceImages)
	for _, version := range []string{"8.0.1", "8.0.2"} {
		until := f.profile.Ready.ValidUntil.Add(5 * time.Minute)
		f.catalogs["services:mongo"] = reuseServiceCatalog(version, until)
		if err := f.reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		ready := f.profile.Ready
		if ready.WorkspaceBuildKey != before.WorkspaceBuildKey || ready.LocalImage != before.LocalImage || ready.BaseImage != before.BaseImage || !ready.ValidUntil.Equal(until) || ready.Services[0].Version != version || len(f.queue.artifacts) != 1 {
			t.Fatalf("service renewal did not publish on reused image: %+v", ready)
		}
	}
	if f.publications != 3 || len(verify.versions) != 2 || verify.versions[1] != "8.0.2" {
		t.Fatalf("service checks and writes: publications=%d versions=%v", f.publications, verify.versions)
	}
}
