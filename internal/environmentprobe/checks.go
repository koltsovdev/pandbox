package environmentprobe

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"time"

	"github.com/koltsovdev/pandbox/internal/diagnostics"
	"github.com/koltsovdev/pandbox/internal/environment"
	"github.com/koltsovdev/pandbox/internal/provisioning"
	"github.com/koltsovdev/pandbox/internal/repositories"
	appRuntime "github.com/koltsovdev/pandbox/internal/runtime"
	"github.com/koltsovdev/pandbox/internal/session"
)

//go:embed mise_launch.mjs
var miseLaunch string

//go:embed workspace_checks.mjs
var workspaceChecks string

var checkID = regexp.MustCompile(`^[a-zA-Z0-9:._+-]{1,140}$`)

func miseCommands(ctx context.Context, store Store, selected []environment.Tool) (map[string][]string, error) {
	commands := make(map[string][]string)
	for _, tool := range selected {
		switch tool.ID {
		case "go", "node", "python", "codex", "claude", "gitlab-cli", "github-cli":
			continue // Covered by the shared workspace verifier.
		case "java":
			if tool.Backend == "core:java" {
				continue // Uses java -version as part of the sandbox check.
			}
		}
		commands[tool.ID] = nil
		if tool.Backend == "core:dotnet" {
			// The Linux SDK command also serves the dotnet-core registry alias.
			// https://github.com/jdx/mise/blob/v2026.9.16/src/plugins/core/dotnet.rs#L333-L337
			commands[tool.ID] = []string{"dotnet"}
		}
	}
	if len(commands) == 0 {
		return nil, nil
	}
	registry, err := store.MiseRegistry(ctx)
	if err != nil {
		return nil, err
	}
	for _, entry := range registry.Entries {
		if _, selected := commands[entry.ID]; selected && len(entry.Bins) > 0 {
			commands[entry.ID] = entry.Bins
		}
	}
	return commands, nil
}

type workspaceCheckInput struct {
	Token        string
	GitHub       string
	GitLab       string
	Services     []string
	MiseCommands map[string][]string
}

func runChecks(ctx context.Context, runtime appRuntime.AgentRuntime, record session.Record, commands map[string][]string) (environment.ProbeResult, error) {
	granted := make(map[string]session.GitAccess, 2)
	for _, access := range record.Lifecycle.Provision.Spec.Preparation.GitAccess {
		granted[access.Source] = access
	}
	if granted[repositories.SourceGitHub].Host == "" || granted[repositories.SourceGitLab].Host == "" {
		return environment.ProbeResult{Code: "sandbox_git_grants_missing", Reason: "The temporary sandbox did not receive both Git access fixtures."}, nil
	}
	services := make([]string, 0, len(record.Environment.Services))
	for _, service := range record.Environment.Services {
		services = append(services, service.ID)
	}
	input, _ := json.Marshal(workspaceCheckInput{
		Token: provisioning.ProbeGitToken, GitHub: granted[repositories.SourceGitHub].Host,
		GitLab: granted[repositories.SourceGitLab].Host, Services: services, MiseCommands: commands,
	})
	started := time.Now()
	result, err := appRuntime.RunManaged(ctx, runtime, record.RuntimeIdentity(), appRuntime.RunRequest{
		Argv:       []string{"/usr/local/bin/node", "--input-type=module", "-e", miseLaunch + "\n" + workspaceChecks, string(input)},
		WorkingDir: "/workspace/repo",
		Timeout:    170 * time.Second,
	})
	if err != nil || ctx.Err() != nil {
		return unavailable(), errors.Join(err, ctx.Err())
	}
	var receipt struct {
		OK        bool   `json:"ok"`
		Check     string `json:"check"`
		Reason    string `json:"reason"`
		Retryable bool   `json:"retryable"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(result.Stdout))), &receipt); err != nil {
		return unavailable(), diagnostics.At("sandbox_check_receipt", "invalid_probe_receipt", started, err,
			slog.String("process_status", diagnostics.ID(result.Status)), slog.Int("exit_code", result.ExitCode))
	}
	if result.ExitCode == 0 && result.Status == "succeeded" && receipt.OK {
		return environment.ProbeResult{}, nil
	}
	reason := "A local check in the temporary sandbox failed."
	if checkID.MatchString(receipt.Check) {
		reason = "The temporary sandbox failed the " + receipt.Check + " check."
		if receipt.Reason == "no_declared_command" {
			reason = "There is no declared command to verify for " + strings.TrimPrefix(receipt.Check, "installed:") + " in the temporary sandbox."
		}
	}
	return environment.ProbeResult{Code: "sandbox_confirmation_check_failed", Reason: reason, Retryable: receipt.Retryable}, nil
}
