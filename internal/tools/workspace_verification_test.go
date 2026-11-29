package tools

import (
	"encoding/json"
	"github.com/koltsovdev/pandbox/internal/environment"
	"strings"
	"testing"
)

func testWorkspaceVerification(a Artifact, image string) *WorkspaceVerification {
	profile := `{"uid":1000,"path":"/opt/pandbox/tools/bin:/usr/bin:/bin","environment":{}}`
	checks := workspaceChecks(a.Environment)
	for i := range checks {
		checks[i].Status = CapabilityVerified
		if checks[i].ID == "go-native-workflow" {
			checks[i].UID = 1000
			checks[i].DurationMS = 1
			checks[i].Steps = []string{"identity", "configuration", "compile", "run", "test", "race"}
		}
		if checks[i].ID == "python-public-workflow" {
			checks[i].UID = 1000
			checks[i].DurationMS = 1
			checks[i].Steps = []string{"identity", "interpreter", "pip", "standard-library", "venv", "venv-fixture"}
		}
	}
	return &WorkspaceVerification{Image: image, Platform: a.Platform, ProfileDigest: sha256Hex([]byte(profile)), ProfileJSON: profile, Checks: checks}
}

func TestWorkspaceVerificationGatesReady(t *testing.T) {
	a := Artifact{Kind: ArtifactWorkspaceEnvironment, Platform: "linux/amd64", Environment: &environment.Resolution{Tools: []environment.Tool{{ID: "node", Version: "18.20.8"}}, Browser: &environment.BrowserChoice{ID: "playwright-chromium", Version: "1.60.0"}}}
	image := "sha256:" + strings.Repeat("a", 64)
	for _, test := range []struct {
		name   string
		mutate func(*WorkspaceVerification)
		valid  bool
	}{
		{"complete", func(*WorkspaceVerification) {}, true},
		{"wrong image", func(p *WorkspaceVerification) { p.Image = "other" }, false},
		{"wrong platform", func(p *WorkspaceVerification) { p.Platform = "linux/arm64" }, false},
		{"wrong profile digest", func(p *WorkspaceVerification) { p.ProfileDigest = strings.Repeat("b", 64) }, false},
		{"missing check", func(p *WorkspaceVerification) { p.Checks = p.Checks[:1] }, false},
		{"broken npm", func(p *WorkspaceVerification) {
			p.Checks[1].Status = "failed"
			p.Checks[1].Reason = "Node.js: npm could not start"
		}, false},
		{"missing public browser", func(p *WorkspaceVerification) { p.Checks[2].Status = "failed" }, false},
		{"wrong version", func(p *WorkspaceVerification) { p.Checks[1].Version = "22.23.3" }, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			p := testWorkspaceVerification(a, image)
			test.mutate(p)
			err := validateWorkspaceVerification(a, image, p)
			if (err == nil) != test.valid {
				t.Fatalf("validation=%v valid=%v", err, test.valid)
			}
		})
	}
	if validateWorkspaceVerification(a, image, nil) == nil {
		t.Fatal("absent verification accepted")
	}
}

func TestWorkspaceBuildContractIncludesActivationAndVerification(t *testing.T) {
	originalActivation, originalVerify := workspaceActivation, workspaceVerify
	defer func() { workspaceActivation = originalActivation; workspaceVerify = originalVerify }()
	before := WorkspaceBuildContract()
	workspaceActivation = append(append([]byte{}, originalActivation...), []byte("\n// changed activation")...)
	if WorkspaceBuildContract() == before {
		t.Fatal("activation change reused old build identity")
	}
	workspaceActivation = originalActivation
	workspaceVerify = append(append([]byte{}, originalVerify...), []byte("\n// changed consumer")...)
	if WorkspaceBuildContract() == before {
		t.Fatal("consumer change reused old build identity")
	}
}

func TestWorkspaceMiseStepsDisableVersionHostToMatchFrozenLock(t *testing.T) {
	var miseSteps []string
	for _, instruction := range strings.Split(workspaceEnvironmentDockerfile, "\nRUN ") {
		if strings.Contains(instruction, "MISE_DATA_DIR=") {
			miseSteps = append(miseSteps, instruction)
		}
	}
	if len(miseSteps) != 3 {
		t.Fatalf("workspace Dockerfile has %d mise setup steps, want 3", len(miseSteps))
	}
	for index, instruction := range miseSteps {
		if !strings.Contains(instruction, "MISE_USE_VERSIONS_HOST=0") {
			t.Errorf("workspace mise step %d does not disable the versions host", index+1)
		}
	}
}

func TestWorkspaceEvidenceSurvivesCodexJSONUpdate(t *testing.T) {
	a := Artifact{Platform: "linux/amd64"}
	p := ArtifactEvidence{Workspace: testWorkspaceVerification(a, "image")}
	raw, _ := json.Marshal(p)
	updated, err := ParseArtifactEvidence(string(raw))
	if err != nil {
		t.Fatal(err)
	}
	updated.Codex = &CodexCapabilityReport{PlainTUI: CapabilityResult{Status: CapabilityVerified}}
	raw, _ = json.Marshal(updated)
	result, _ := ParseArtifactEvidence(string(raw))
	if result.Workspace == nil || result.Workspace.ProfileDigest != p.Workspace.ProfileDigest || result.Workspace.Checks[0].Status != CapabilityVerified {
		t.Fatal("Codex update lost workspace evidence")
	}
}

func TestGoWorkspaceRequiresExecutedWorkflow(t *testing.T) {
	a := Artifact{Platform: "linux/amd64", Environment: &environment.Resolution{Tools: []environment.Tool{{ID: "go", Version: "1.19.13", Backend: "core:go"}}}}
	image := "sha256:" + strings.Repeat("c", 64)
	for _, tc := range []struct {
		name   string
		mutate func(*WorkspaceVerification)
		valid  bool
	}{
		{"executed", func(*WorkspaceVerification) {}, true},
		{"old empty installed Go", func(p *WorkspaceVerification) { p.Checks[1].ID = "installed:go"; p.Checks[1].Steps = nil }, false},
		{"no commands executed", func(p *WorkspaceVerification) { p.Checks[1].Steps = nil }, false},
		{"race skipped", func(p *WorkspaceVerification) { p.Checks[1].Steps = p.Checks[1].Steps[:5] }, false},
		{"root", func(p *WorkspaceVerification) { p.Checks[1].UID = 0 }, false},
		{"wrong backend", func(p *WorkspaceVerification) { p.Checks[1].Backend = "other:go" }, false},
		{"duplicate check", func(p *WorkspaceVerification) { p.Checks[1] = p.Checks[0] }, false},
		{"failed", func(p *WorkspaceVerification) { p.Checks[1].Status = "failed" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := testWorkspaceVerification(a, image)
			tc.mutate(p)
			if err := validateWorkspaceVerification(a, image, p); (err == nil) != tc.valid {
				t.Fatalf("validation=%v valid=%v", err, tc.valid)
			}
		})
	}
	if workspaceGoPrerequisites(a) != "1" || workspaceGoPrerequisites(Artifact{}) != "0" {
		t.Fatal("Go prerequisites do not follow frozen selection")
	}
	a.Environment.Tools[0].ID = "node"
	if workspaceGoPrerequisites(a) != "0" {
		t.Fatal("non-Go image installs build prerequisites")
	}
}
func TestWorkspaceContractIncludesInstallationMetadata(t *testing.T) {
	original := workspaceInstallation
	defer func() { workspaceInstallation = original }()
	before := WorkspaceBuildContract()
	workspaceInstallation = append(append([]byte{}, original...), []byte("// changed metadata")...)
	if WorkspaceBuildContract() == before {
		t.Fatal("installation helper changed without invalidating images")
	}
}

func TestPythonWorkspaceRequiresExecutedPublicWorkflow(t *testing.T) {
	a := Artifact{Platform: "linux/amd64", Environment: &environment.Resolution{Tools: []environment.Tool{{ID: "python", Version: "3.13.0", Backend: "core:python"}}}}
	image := "sha256:" + strings.Repeat("d", 64)
	for _, tc := range []struct {
		name   string
		mutate func(*WorkspaceVerification)
		valid  bool
	}{
		{"complete", func(*WorkspaceVerification) {}, true},
		{"old directory-only check", func(p *WorkspaceVerification) { p.Checks[1].ID = "installed:python"; p.Checks[1].Steps = nil }, false},
		{"pip skipped", func(p *WorkspaceVerification) {
			p.Checks[1].Steps = []string{"identity", "interpreter", "standard-library", "venv", "venv-fixture"}
		}, false},
		{"virtual environment skipped", func(p *WorkspaceVerification) {
			p.Checks[1].Steps = []string{"identity", "interpreter", "pip", "standard-library"}
		}, false},
		{"wrong user", func(p *WorkspaceVerification) { p.Checks[1].UID = 0 }, false},
		{"zero duration", func(p *WorkspaceVerification) { p.Checks[1].DurationMS = 0 }, false},
		{"wrong version", func(p *WorkspaceVerification) { p.Checks[1].Version = "3.14.0" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proof := testWorkspaceVerification(a, image)
			tc.mutate(proof)
			if err := validateWorkspaceVerification(a, image, proof); (err == nil) != tc.valid {
				t.Fatalf("validation=%v valid=%v", err, tc.valid)
			}
		})
	}
}
