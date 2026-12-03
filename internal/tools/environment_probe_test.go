package tools

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/environment"
)

func TestEnvironmentConfirmationRetriesOnlyProvenTransientFailures(t *testing.T) {
	for _, tc := range []struct {
		name       string
		serviceErr error
		rpcErr     error
		reply      environment.ProbeResult
		wantClass  FailureClass
		wantCode   string
		wantCalls  int
		outcome    profilePublicationOutcome
	}{
		{name: "service timeout", serviceErr: context.DeadlineExceeded, wantClass: FailureInfrastructure},
		{name: "service permission denied", serviceErr: errors.New("permission denied"), wantClass: FailureConfiguration},
		{name: "safe RPC reply", reply: environment.ProbeResult{Retryable: true, Code: environment.ProbeBusyCode},
			wantClass: FailureInfrastructure, wantCode: environment.ProbeBusyCode, wantCalls: 1, outcome: profilePublicationDeferred},
		{name: "RPC timeout", rpcErr: context.DeadlineExceeded, reply: environment.ProbeResult{Retryable: true, Code: environment.ProbeBusyCode},
			wantClass: FailureConfiguration, wantCode: "sandbox_confirmation_unavailable", wantCalls: 1},
		{name: "ambiguous RPC", rpcErr: io.ErrUnexpectedEOF, reply: environment.ProbeResult{Published: true, Retryable: true}, wantClass: FailureConfiguration, wantCalls: 1},
		{name: "explicit stale reply", reply: environment.ProbeResult{Stale: true}, wantClass: FailureConfiguration, wantCode: "sandbox_confirmation_superseded", wantCalls: 1, outcome: profilePublicationStale},
	} {
		t.Run(tc.name, func(t *testing.T) {
			profile := environment.Profile{ID: "profile", OwnerID: "owner", Revision: 1}
			queue := &profileArtifactQueue{artifacts: map[string]Artifact{}}
			store := &profileWorkerStore{profile: profile, queue: queue}
			calls := 0
			worker := &Worker{id: "worker", repository: queue, now: time.Now, config: WorkerConfig{
				ServiceImages: probeMaterializer{err: tc.serviceErr},
				EnvironmentProbe: func(context.Context, environment.ProbeRequest) (environment.ProbeResult, error) {
					calls++
					return tc.reply, tc.rpcErr
				},
			}}
			outcome, _ := worker.confirmEnvironmentCandidate(t.Context(), store, profile, environment.Resolution{
				EnvironmentFingerprint: "candidate", Services: []environment.Service{{ID: "redis"}},
			})
			wantOutcome := tc.outcome
			if wantOutcome == "" {
				wantOutcome = profilePublicationUnconfirmed
			}
			if outcome != wantOutcome {
				t.Fatalf("publication outcome = %s, want %s", outcome, wantOutcome)
			}
			if calls != tc.wantCalls || len(store.preparationFailures) != 1 || store.preparationFailures[0].Class != tc.wantClass {
				t.Fatalf("calls=%d failures=%+v, want %d calls and %s", calls, store.preparationFailures, tc.wantCalls, tc.wantClass)
			}
			if tc.wantCode != "" && store.preparationFailures[0].Code != tc.wantCode {
				t.Fatalf("failure code = %q, want %q", store.preparationFailures[0].Code, tc.wantCode)
			}
		})
	}
}

type probeMaterializer struct{ err error }

func (m probeMaterializer) Materialize(context.Context, environment.Service, string) error {
	return m.err
}
