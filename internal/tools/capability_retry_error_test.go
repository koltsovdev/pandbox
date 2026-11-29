package tools

import (
	"context"
	"errors"
	"testing"
)

type failedCapabilityProbe struct{}

func (failedCapabilityProbe) ReprobeCapabilities(context.Context, Artifact) (string, error) {
	return "", errors.New("probe transport unavailable")
}
func TestDeferredCapabilityProbeStillReportsFailure(t *testing.T) {
	repo := &capabilityRetryRepository{artifact: Artifact{BuildKey: "artifact", CapabilityRetryGeneration: 1}}
	worker, err := NewWorker(repo, []ReleaseProvider{providerStub{}}, &capabilityRetryBuilder{}, WorkerConfig{Service: ServiceConfig{BaseImage: "base"}})
	if err != nil {
		t.Fatal(err)
	}
	worker.id = "worker"
	handled, err := worker.retryCapabilities(context.Background(), repo, failedCapabilityProbe{})
	if !handled || err == nil || repo.completed {
		t.Fatal("saved retry was reported as successful capability recovery", handled, err)
	}
}
