package tools

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os/exec"
	"strings"
	"sync"
	"time"
)

const ArtifactMaxAttempts int64 = 3
const ArtifactCycleBudget = 62 * time.Minute
const ArtifactRetryCooldown = 30 * time.Second
const ArtifactVerificationTimeout = 30 * time.Second

type ArtifactProgress struct {
	Stage          string    `bson:"stage" json:"stage"`
	StageStartedAt time.Time `bson:"stage_started_at" json:"stage_started_at"`
	LastProgressAt time.Time `bson:"last_progress_at" json:"last_progress_at"`
	Revision       int64     `bson:"revision" json:"revision"`
}
type WorkerCondition struct {
	Identity        string       `bson:"identity" json:"identity"`
	Status          string       `bson:"status" json:"status"`
	ObservedAt      time.Time    `bson:"observed_at" json:"observed_at"`
	ValidUntil      time.Time    `bson:"valid_until" json:"valid_until"`
	Code            string       `bson:"code,omitempty" json:"code,omitempty"`
	Class           FailureClass `bson:"class,omitempty" json:"class,omitempty"`
	Message         string       `bson:"message,omitempty" json:"message,omitempty"`
	probeStep       dependencyStep
	probeDurationMS int64
}

func (c *WorkerCondition) PublicAt(now time.Time) *WorkerCondition {
	if c == nil {
		return nil
	}
	out := *c
	if !now.Before(out.ValidUntil) {
		out.Status = "unknown"
	}
	return &out
}

type progressContextKey struct{}
type buildProgressSink func(string) error
type buildxVertexObserverKey struct{}
type buildxVertexObserver func(buildxStatus)

func reportBuildProgress(ctx context.Context, stage string) error {
	sink, _ := ctx.Value(progressContextKey{}).(buildProgressSink)
	if sink == nil {
		return nil
	}
	return sink(stage)
}

// BuildKit rawjson status vertices prove publication only when the exporter
// vertex is reported started. Unknown formats keep the combined stage.
type buildxProgressParser struct {
	mu           sync.Mutex
	pending      []byte
	dropping     bool
	stage        string
	ctx          context.Context
	observe      buildxVertexObserver
	failure      error
	measurements map[string]buildVertexMeasurement
}

func (p *buildxProgressParser) Write(data []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, b := range data {
		if b == '\n' {
			if !p.dropping {
				p.event(p.pending)
			}
			p.pending = p.pending[:0]
			p.dropping = false
			continue
		}
		if !p.dropping {
			if len(p.pending) >= 64<<10 {
				p.pending = p.pending[:0]
				p.dropping = true
			} else {
				p.pending = append(p.pending, b)
			}
		}
	}
	return len(data), nil
}

type buildVertexMeasurement struct {
	Kind    string
	Cached  bool
	Seconds float64
}

func buildVertexKind(name string) string {
	name = strings.ToLower(name)
	switch {
	case strings.Contains(name, "[dependencies ") && (strings.Contains(name, "mise --no-hooks install --locked") || strings.Contains(name, "npm ci --omit=dev")):
		return "acquisition"
	case strings.Contains(name, "run_probe managed_exec"):
		return "capability_verification"
	case strings.HasPrefix(name, "exporting") || strings.HasPrefix(name, "loading"):
		return "export"
	}
	return ""
}

func (p *buildxProgressParser) measurement(event buildxStatus) {
	if event.Completed == nil || event.ID == "" {
		return
	}
	kind := buildVertexKind(event.Name)
	if kind == "" {
		return
	}
	if p.measurements == nil {
		p.measurements = make(map[string]buildVertexMeasurement)
	}
	if _, exists := p.measurements[event.ID]; !exists && len(p.measurements) >= 128 {
		return
	}
	elapsed := 0.0
	if event.Started != nil {
		elapsed = max(0, event.Completed.Sub(*event.Started).Seconds())
	}
	p.measurements[event.ID] = buildVertexMeasurement{Kind: kind, Cached: event.Cached, Seconds: elapsed}
}

type buildxStatus struct {
	Name      string     `json:"name"`
	ID        string     `json:"id"`
	Digest    string     `json:"digest"`
	Started   *time.Time `json:"started"`
	Completed *time.Time `json:"completed"`
	Cached    bool       `json:"cached"`
}

func (p *buildxProgressParser) event(line []byte) {
	if p.failure != nil {
		return
	}
	// Buildx rawjson serializes SolveStatus envelopes, containing vertexes
	// and statuses. A started, uncached publishing event proves the transition;
	// completed-only batches and unknown formats keep the combined stage.
	var batch struct {
		Vertexes []buildxStatus `json:"vertexes"`
		Statuses []buildxStatus `json:"statuses"`
	}
	if json.Unmarshal(line, &batch) != nil {
		return
	}
	// Buildx versions emit either individual vertices or SolveStatus envelopes.
	if len(batch.Vertexes) == 0 && len(batch.Statuses) == 0 {
		var event buildxStatus
		if json.Unmarshal(line, &event) != nil {
			return
		}
		batch.Vertexes = append(batch.Vertexes, event)
	}
	for _, event := range append(batch.Vertexes, batch.Statuses...) {
		if event.ID == "" {
			event.ID = event.Digest
		}
		if p.observe != nil && (event.Name != "" || event.ID != "") {
			p.observe(event)
		}
		p.measurement(event)
		if event.Started == nil || event.Completed != nil || event.Cached {
			continue
		}
		name := strings.ToLower(event.Name)
		if name == "" {
			name = strings.ToLower(event.ID)
		}
		if buildVertexKind(name) == "export" {
			if p.stage != "materializing" {
				p.stage = "materializing"
				p.failure = reportBuildProgress(p.ctx, p.stage)
			}
		}
	}

}

func runBuildx(ctx context.Context, binary string, args []string) ([]byte, error) {
	return runBuildxStage(ctx, binary, args, "materializing")
}
func runBuildxStage(ctx context.Context, binary string, args []string, stage string) ([]byte, error) {
	if err := reportBuildProgress(ctx, "building"); err != nil {
		return nil, err
	}
	command := exec.Command(binary, append(args, "--progress=rawjson")...)
	observer, _ := ctx.Value(buildxVertexObserverKey{}).(buildxVertexObserver)
	parser := &buildxProgressParser{ctx: ctx, observe: observer}
	output, err := runOwnedCommandObserved(ctx, command, parser)
	parser.mu.Lock()
	progressErr := parser.failure
	cached, executed := 0, 0
	acquisitionSeconds, exportSeconds, capabilitySeconds := 0.0, 0.0, 0.0
	for _, measurement := range parser.measurements {
		switch measurement.Kind {
		case "acquisition":
			if measurement.Cached {
				cached++
			} else {
				executed++
			}
			acquisitionSeconds += measurement.Seconds
		case "capability_verification":
			capabilitySeconds += measurement.Seconds
		case "export":
			exportSeconds += measurement.Seconds
		}
	}
	parser.mu.Unlock()
	if progressErr != nil {
		return output, progressErr
	}
	if err != nil {
		return output, classifyArtifactExecution(err, output, stage, ctx.Err())
	}
	log.Printf("buildx phases dependency_cached=%d dependency_executed=%d acquisition_seconds=%.3f export_vertex_seconds=%.3f capability_verification_seconds=%.3f", cached, executed, acquisitionSeconds, exportSeconds, capabilitySeconds)
	if err := reportBuildProgress(ctx, "verifying"); err != nil {
		return output, err
	}
	return output, nil
}

// All recipes and dependency probes use the same stage-aware classifier. A
// known registry cause takes precedence over cancellation at the outer deadline.
func classifyArtifactExecution(err error, output []byte, stage string, contextErr error) error {
	var classified *ClassifiedError
	if errors.As(err, &classified) {
		return err
	}
	message := strings.ToLower(string(output))
	result := &ClassifiedError{Class: FailureBuild, Code: "build_recipe_failed", Stage: stage, Message: "The image recipe could not be built.", Details: boundedCommandOutput(output), Err: err}
	registry := stage == "publisher_probe" || stage == "publishing" || stage == "digest_pull" || strings.Contains(message, "failed to push") || strings.Contains(message, "pushing layers") || strings.Contains(message, "pushing manifest")
	if strings.Contains(message, "no space left on device") || strings.Contains(message, "enospc") {
		result.Class = FailureConfiguration
		result.Code = "artifact_storage_full"
		result.Message = "Docker storage is full. Restore free space before retrying preparation."
	} else if strings.Contains(message, "permission denied") || strings.Contains(message, "status code 403") || strings.Contains(message, "forbidden") {
		result.Class = FailureConfiguration
		result.Code = "artifact_operation_denied"
		result.Message = "Docker denied the required local image operation."
	} else if registry && (strings.Contains(message, "x509:") || strings.Contains(message, "certificate") || strings.Contains(message, "tls: failed")) {
		result.Class = FailureConfiguration
		result.Code = "registry_tls_failed"
		result.Message = "The image registry certificate could not be verified."
	} else if registry && (strings.Contains(message, "unauthorized") || strings.Contains(message, "authentication required") || strings.Contains(message, "denied") || strings.Contains(message, "status code 401") || strings.Contains(message, "status code 403")) {
		result.Class = FailureConfiguration
		result.Code = "registry_auth_failed"
		result.Message = "The image registry rejected publication credentials."
	} else if buildxDependencyFailure(output) {
		result.Class = FailureInfrastructure
		result.Code = "build_dependency_unavailable"
		result.Message = "A build dependency is unavailable."
		if registry {
			result.Code = "registry_unavailable"
			result.Message = "The image registry is unavailable."
		}
	} else if requiredCapabilityUnsupported(output) {
		result.Class = FailureCompatibility
		result.Code = "required_contract_unsupported"
		result.Stage = "capability_probe"
		result.Message = "The selected tool does not support the required runtime contract."
	} else if capabilityProbeUnavailable(output) {
		result.Class = FailureInfrastructure
		result.Code = "capability_probe_unavailable"
		result.Stage = "capability_probe"
		result.Message = "The capability check could not be completed."
	} else if contextErr != nil {
		result.Class = FailureInfrastructure
		result.Code = "builder_interrupted"
		result.Message = "The image operation exceeded its time limit or was interrupted."
		result.Err = contextErr
	} else if stage == "local_materializer_probe" {
		result.Class = FailureInfrastructure
		result.Code = "local_materializer_probe_unknown"
		result.Message = "The local image materialization check did not complete."
	} else if !strings.Contains(message, "did not complete successfully") && !strings.Contains(message, "failed to solve") {
		result.Code = "build_failure_unknown"
		result.Message = "The image build stopped without a confirmed cause."
	}
	return result
}

type artifactExecutionRepository interface {
	StartArtifactExecution(context.Context, Artifact, time.Time) (Artifact, bool, error)
	DeferArtifactDependency(context.Context, Artifact, Failure, time.Time) (bool, error)
}
