package httpapi

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/environment"
)

type readinessProfileStore struct {
	ProfileRepository
	profile environment.Profile
}

func (s readinessProfileStore) ListEnvironmentProfiles(context.Context, string) ([]environment.Profile, error) {
	return []environment.Profile{s.profile}, nil
}

func TestProfileListProjectsExpiredLatestFromSharedAdmission(t *testing.T) {
	ready := &environment.Resolution{WorkspaceImage: "image", EnvironmentFingerprint: "same", ValidUntil: time.Now().Add(-time.Second)}
	profile := environment.Profile{ID: "default", Status: "ready", Definition: environment.Definition{Tools: []environment.ToolChoice{{ID: "go", Selector: environment.Selector{Kind: environment.SelectLatest}}}}, Desired: ready, Ready: ready}
	response := httptest.NewRecorder()
	profileAPI{store: readinessProfileStore{profile: profile}}.list(response, httptest.NewRequest("GET", "/v1/environment-profiles", nil), "owner")
	var result struct {
		Profiles   []environment.Profile `json:"profiles"`
		ServerTime time.Time             `json:"server_time"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if response.Code != 200 || len(result.Profiles) != 1 || result.Profiles[0].Status != "preparing" || result.ServerTime.IsZero() || profile.Status != "ready" {
		t.Fatalf("expired projection = status %d, %+v", response.Code, result)
	}
}
