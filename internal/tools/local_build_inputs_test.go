package tools

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/koltsovdev/pandbox/internal/diagnostics"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func inputTransportFixture(t *testing.T) (BuildxBuilder, string, *localBuildInputs) {
	t.Helper()
	root := t.TempDir()
	labels := map[string]string{"io.pandbox.resource.managed": "true", "io.pandbox.resource.scope": "42", "io.pandbox.resource.owner": "100", "io.pandbox.resource.fence": "7:0"}
	binding := &localBuildInputs{Schema: 1, EngineID: "engine-test", Platform: "linux/arm64", Builder: "pandbox-ci-builder-100", BuilderNode: "pandbox-ci-builder-1000", BuilderContainerID: strings.Repeat("b", 64), RegistryContainerID: strings.Repeat("c", 64), RegistryContainerName: "pandbox-local-inputs-100", CgroupParent: "job-100.slice", Repository: "127.0.0.1:5001/pandbox-ci-inputs/42/100/7-0", ResourceLabels: labels, BuilderLabels: map[string]string{"org.example.native-buildx": "present"}, InputIDs: []string{"sha256:" + strings.Repeat("a", 64)}}
	binding.RegistryMemoryBytes = 512 << 20
	binding.RegistryPidsLimit = 64
	binding.DriverOptions = map[string]string{"network": "host", "cgroup-parent": binding.CgroupParent, "memory": "3221225472", "memory-swap": "6442450944", "cpu-period": "100000", "cpu-quota": "400000"}
	config := []byte("[registry.\"127.0.0.1:5001\"]\nhttp=true\n")
	binding.BuildkitConfigSHA256 = fmt.Sprintf("%x", sha256.Sum256(config))
	if err := os.WriteFile(filepath.Join(root, "pandbox-owned-buildkit.toml"), config, 0600); err != nil {
		t.Fatal(err)
	}
	write := func(name string, value any) {
		t.Helper()
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(root, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(localBuildInputsFile, binding)
	write("engine.json", map[string]any{"ID": "engine-test", "OSType": "linux", "Architecture": "arm64"})
	write("builder.json", map[string]any{"Name": binding.Builder, "Driver": "docker-container", "Nodes": []map[string]string{{"Name": binding.BuilderNode, "Endpoint": "unix:///var/run/docker.sock"}}})
	write("container.json", map[string]any{"Id": binding.BuilderContainerID, "State": map[string]bool{"Running": true}, "HostConfig": map[string]any{"CgroupParent": binding.CgroupParent, "NetworkMode": "host", "Memory": int64(3 << 30), "MemorySwap": int64(6 << 30), "CpuPeriod": 100000, "CpuQuota": 400000}, "Config": map[string]any{"Labels": binding.BuilderLabels}})
	write("replacement-container.json", map[string]any{"Id": strings.Repeat("0", 64)})
	write("registry.json", map[string]any{"Id": binding.RegistryContainerID, "State": map[string]bool{"Running": true}, "HostConfig": map[string]any{"CgroupParent": binding.CgroupParent, "Memory": binding.RegistryMemoryBytes, "MemorySwap": binding.RegistryMemoryBytes, "PidsLimit": 64}, "Config": map[string]any{"Labels": labels}, "NetworkSettings": map[string]any{"Ports": map[string]any{"5000/tcp": []map[string]string{{"HostIp": "127.0.0.1", "HostPort": "5001"}}}}})
	for name, id := range map[string]string{"base": "a", "dynamic": "d", "foreign": "e"} {
		own := labels
		if name == "base" || name == "foreign" {
			own = nil
		}
		write(name+".json", map[string]any{"Id": "sha256:" + strings.Repeat(id, 64), "Os": "linux", "Architecture": "arm64", "Config": map[string]any{"Labels": own}})
		write(name+"-published.json", map[string]any{"Id": "sha256:" + strings.Repeat(id, 64), "Os": "linux", "Architecture": "arm64", "Config": map[string]any{"Labels": own}, "RepoDigests": []string{binding.Repository + "@sha256:" + strings.Repeat("f", 64)}})
	}
	script := `#!/bin/sh
set -eu
printf '%s\n' "$*" >> "$INPUT_FIXTURE/commands"
case "$1 $2" in
 'info --format') cat "$INPUT_FIXTURE/engine.json";;
 'container inspect') case "$*" in *pandbox-local-inputs-100) cat "$INPUT_FIXTURE/registry.json";; *) cat "$INPUT_FIXTURE/container.json";; esac;;
 'buildx ls') [ "$*" = 'buildx ls --format json' ] || { echo unsupported-list-format >&2; exit 1; }; if [ -f "$INPUT_FIXTURE/list-error" ]; then echo unavailable >&2; exit 1; fi; if [ -f "$INPUT_FIXTURE/needs-attach" ] && [ ! -f "$INPUT_FIXTURE/attached" ]; then printf '{"Name":"default","Driver":"docker","Nodes":[]}\n'; else cat "$INPUT_FIXTURE/builder.json"; fi;;
 'buildx create') touch "$INPUT_FIXTURE/attached";;
 'buildx build') if [ -f "$INPUT_FIXTURE/replace-after-solve" ]; then cp "$INPUT_FIXTURE/replacement-container.json" "$INPUT_FIXTURE/container.json"; fi;;
 'image inspect')
  for ref in "$@"; do :; done
  case "$ref" in
   pandbox-build-base:*) cat "$INPUT_FIXTURE/base.json";;
   pandbox-artifact:*) cat "$INPUT_FIXTURE/dynamic.json";;
   foreign:*) cat "$INPUT_FIXTURE/foreign.json";;
   */7-0:aaaaaaaa*) [ -f "$INPUT_FIXTURE/pushed-a" ] || { echo 'no such image' >&2; exit 1; }; cat "$INPUT_FIXTURE/base-published.json";;
   */7-0:dddddddd*) [ -f "$INPUT_FIXTURE/pushed-d" ] || { echo 'no such image' >&2; exit 1; }; cat "$INPUT_FIXTURE/dynamic-published.json";;
   *) echo 'no such image' >&2;exit 1;;
  esac;;
 'image tag') :;;
 'push '*) case "$2" in *:aaaaaaaa*) touch "$INPUT_FIXTURE/pushed-a";; *:dddddddd*) touch "$INPUT_FIXTURE/pushed-d";; esac; printf 'input: digest: sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff size: 123\n';;
 *) echo unsupported >&2;exit 1;;
esac
`
	binary := filepath.Join(root, "docker")
	if err := os.WriteFile(binary, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("INPUT_FIXTURE", root)
	t.Setenv("DOCKER_CONFIG", root)
	t.Setenv("BUILDX_CONFIG", filepath.Join(root, "private-buildx"))
	t.Setenv("DOCKER_HOST", "unix:///var/run/docker.sock")
	t.Setenv("DOCKER_CONTEXT", "")
	return BuildxBuilder{DockerBinary: binary, OwnerScope: "installation", ImageLabels: labels}, root, binding
}

func TestExplicitLocalInputsUseExactOwnedBuilderAndImmutableContexts(t *testing.T) {
	b, root, binding := inputTransportFixture(t)
	if err := b.Preflight(t.Context()); err != nil {
		t.Fatal(err)
	}
	args, err := b.LocalBuildContextArguments(t.Context(), "pandbox-build-base:one", "pandbox-artifact:dynamic")
	if err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(args, " ")
	if !strings.Contains(joined, "--builder "+binding.Builder) || strings.Count(joined, "--build-context") != 2 || strings.Count(joined, "@sha256:"+strings.Repeat("f", 64)) != 2 || strings.Contains(joined, "docker-image://sha256:") {
		t.Fatalf("unexpected native arguments: %v", args)
	}
	// A later operation reuses acknowledged input publication, not its result.
	if _, err = b.LocalBuildContextArguments(t.Context(), "pandbox-build-base:one"); err != nil {
		t.Fatal(err)
	}
	commands, _ := os.ReadFile(filepath.Join(root, "commands"))
	if strings.Count(string(commands), "\npush ") != 2 {
		t.Fatalf("publication repeated: %s", commands)
	}
	if strings.Contains(string(commands), "buildx build") || strings.Contains(string(commands), "--bootstrap") {
		t.Fatal("input transport dispatched/recreated a builder")
	}
}

func TestExplicitLocalInputsRejectForeignLocalImage(t *testing.T) {
	b, root, _ := inputTransportFixture(t)
	if _, err := b.LocalBuildContextArguments(t.Context(), "foreign:input"); err == nil {
		t.Fatal("foreign image accepted")
	}
	commands, _ := os.ReadFile(filepath.Join(root, "commands"))
	if strings.Contains(string(commands), "\npush ") || strings.Contains(string(commands), "image tag") {
		t.Fatal("foreign data published before ownership rejection")
	}
}

func TestExplicitLocalInputsAcceptGenericOwnedNamesAndBounds(t *testing.T) {
	b, root, binding := inputTransportFixture(t)
	oldRepository, oldBuilder, oldNode, oldRegistry := binding.Repository, binding.Builder, binding.BuilderNode, binding.RegistryContainerName
	binding.Builder, binding.BuilderNode, binding.RegistryContainerName = "independent-builder", "custom-node", "private-registry"
	binding.Repository, binding.RegistryPidsLimit = "127.0.0.1:5001/artifacts/sandbox-team", 96
	binding.ResourceLabels = map[string]string{"org.example.owner": "workload-alpha", "org.example.lease": "lease-one"}
	b.ImageLabels = binding.ResourceLabels
	for _, name := range []string{"builder.json", "registry.json", "base-published.json", "dynamic.json", "dynamic-published.json", "docker"} {
		file := filepath.Join(root, name)
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		text := strings.NewReplacer(oldNode, binding.BuilderNode, oldBuilder, binding.Builder, oldRegistry, binding.RegistryContainerName, oldRepository, binding.Repository, "/7-0:", "/sandbox-team:").Replace(string(data))
		if name != "docker" {
			var value map[string]any
			if err := json.Unmarshal([]byte(text), &value); err != nil {
				t.Fatal(err)
			}
			if config, ok := value["Config"].(map[string]any); ok {
				config["Labels"] = binding.ResourceLabels
			}
			if name == "registry.json" {
				value["HostConfig"].(map[string]any)["PidsLimit"] = binding.RegistryPidsLimit
			}
			data, err = json.Marshal(value)
			if err != nil {
				t.Fatal(err)
			}
		} else {
			data = []byte(text)
		}
		if err := os.WriteFile(file, data, 0700); err != nil {
			t.Fatal(err)
		}
	}
	data, _ := json.Marshal(binding)
	if err := os.WriteFile(filepath.Join(root, localBuildInputsFile), data, 0600); err != nil {
		t.Fatal(err)
	}
	args, err := b.LocalBuildContextArguments(t.Context(), "pandbox-build-base:one", "pandbox-artifact:dynamic")
	if err != nil || !strings.Contains(strings.Join(args, " "), "docker-image://"+binding.Repository+"@sha256:") {
		t.Fatalf("generic transport: %v %v", args, err)
	}
}

func TestExplicitLocalBuilderAttachesPrivateMetadataWithoutBootstrap(t *testing.T) {
	b, root, _ := inputTransportFixture(t)
	if err := os.WriteFile(filepath.Join(root, "needs-attach"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := b.Preflight(t.Context()); err != nil {
		t.Fatal(err)
	}
	commands, _ := os.ReadFile(filepath.Join(root, "commands"))
	if !strings.Contains(string(commands), "buildx create --name pandbox-ci-builder-100 --node pandbox-ci-builder-1000 --driver docker-container --buildkitd-config ") || !strings.Contains(string(commands), "--driver-opt memory=3221225472") || !strings.Contains(string(commands), "--driver-opt cgroup-parent=job-100.slice") || !strings.Contains(string(commands), "--driver-opt network=host") || !strings.Contains(string(commands), " unix:///var/run/docker.sock") || strings.Contains(string(commands), "--bootstrap") {
		t.Fatalf("not a metadata-only attachment: %s", commands)
	}
}

func TestExplicitLocalBuilderUsesNativeJSONListAndRejectsAmbiguousOrFailedRecords(t *testing.T) {
	for _, scenario := range []string{"valid", "duplicate", "malformed", "reported error", "command error"} {
		t.Run(scenario, func(t *testing.T) {
			b, root, binding := inputTransportFixture(t)
			path := filepath.Join(root, "builder.json")
			original, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			data := append([]byte("{\"Name\":\"foreign\",\"Driver\":\"docker\",\"Nodes\":[]}\n"), original...)
			switch scenario {
			case "duplicate":
				data = append(append(original, '\n'), original...)
			case "malformed":
				data = []byte("not JSON\n")
			case "reported error":
				data = []byte(fmt.Sprintf("{\"Name\":%q,\"Err\":\"unavailable\"}", binding.Builder))
			case "command error":
				if err := os.WriteFile(filepath.Join(root, "list-error"), nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if err = os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			_, _, err = b.selectedLocalBuilder(t.Context())
			if (err == nil) != (scenario == "valid") {
				t.Fatalf("unexpected selection result: %v", err)
			}
			commands, _ := os.ReadFile(filepath.Join(root, "commands"))
			if !strings.Contains(string(commands), "buildx ls --format json") || strings.Contains(string(commands), "buildx inspect") || strings.Contains(string(commands), "buildx create") {
				t.Fatalf("invalid native selection or fallback: %s", commands)
			}
		})
	}
}

func TestExplicitLocalBuilderReplacementCannotPublishSolveResult(t *testing.T) {
	b, root, binding := inputTransportFixture(t)
	if err := os.WriteFile(filepath.Join(root, "replace-after-solve"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	var saved *MaterializationAttempt
	ctx := context.WithValue(t.Context(), materializationSinkKey{}, materializationSink(func(a *MaterializationAttempt) error { copy := *a; saved = &copy; return nil }))
	a := Artifact{BuildKey: strings.Repeat("a", 64), BuildInputDigest: strings.Repeat("b", 64), Platform: binding.Platform, Claimant: b.OwnerScope, Generation: 1}
	_, err := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: t.TempDir(), Arguments: nil})
	var failure *ClassifiedError
	if err == nil || !errors.As(err, &failure) || failure.Code != "local_builder_identity_changed" || saved == nil || !saved.Dispatched || !saved.Finished || saved.Candidate != nil {
		t.Fatalf("replacement published or lost attempt identity: saved=%+v err=%v", saved, err)
	}
}

func TestExplicitContainerBuilderReusesOwnedRegistryForOutput(t *testing.T) {
	b, _, _ := inputTransportFixture(t)
	args, exporter, err := b.localBuildArguments(t.Context(), localEngineDetails{Containerd: true})
	if err != nil || exporter != "registry-local" || len(args) != 1 || args[0] != "--output=type=image,push=true,registry.insecure=true,oci-mediatypes=true,compression=zstd,compression-level=3" {
		t.Fatalf("args=%v exporter=%s err=%v", args, exporter, err)
	}
}

func TestExplicitLocalBuilderRejectsChangedIdentitiesAndEndpoints(t *testing.T) {
	for _, tc := range []struct {
		name, file string
		mutate     func(map[string]any)
	}{
		{"Engine", "engine.json", func(v map[string]any) { v["ID"] = "another-engine" }},
		{"builder ID", "container.json", func(v map[string]any) { v["Id"] = strings.Repeat("0", 64) }},
		{"builder stopped", "container.json", func(v map[string]any) { v["State"].(map[string]any)["Running"] = false }},
		{"builder cgroup", "container.json", func(v map[string]any) { v["HostConfig"].(map[string]any)["CgroupParent"] = "foreign.slice" }},
		{"builder memory changed", "container.json", func(v map[string]any) { v["HostConfig"].(map[string]any)["Memory"] = float64(4 << 30) }},
		{"registry ID", "registry.json", func(v map[string]any) { v["Id"] = strings.Repeat("0", 64) }},
		{"registry stopped", "registry.json", func(v map[string]any) { v["State"].(map[string]any)["Running"] = false }},
		{"registry cgroup", "registry.json", func(v map[string]any) { v["HostConfig"].(map[string]any)["CgroupParent"] = "foreign.slice" }},
		{"registry old memory", "registry.json", func(v map[string]any) { v["HostConfig"].(map[string]any)["Memory"] = float64(128 << 20) }},
		{"registry excess memory", "registry.json", func(v map[string]any) { v["HostConfig"].(map[string]any)["Memory"] = float64(1 << 30) }},
		{"registry swap", "registry.json", func(v map[string]any) { v["HostConfig"].(map[string]any)["MemorySwap"] = float64(128 << 20) }},
		{"registry pids", "registry.json", func(v map[string]any) { v["HostConfig"].(map[string]any)["PidsLimit"] = float64(65) }},
		{"registry bound missing", localBuildInputsFile, func(v map[string]any) { delete(v, "registry_memory_bytes") }},
		{"registry bound zero", localBuildInputsFile, func(v map[string]any) { v["registry_memory_bytes"] = float64(0) }},
		{"registry bound negative", localBuildInputsFile, func(v map[string]any) { v["registry_memory_bytes"] = float64(-1) }},
		{"registry PID bound missing", localBuildInputsFile, func(v map[string]any) { delete(v, "registry_pids_limit") }},
		{"registry PID bound zero", localBuildInputsFile, func(v map[string]any) { v["registry_pids_limit"] = float64(0) }},
		{"registry ownership", "registry.json", func(v map[string]any) {
			v["Config"].(map[string]any)["Labels"].(map[string]any)["io.pandbox.resource.owner"] = "other"
		}},
		{"registry public binding", "registry.json", func(v map[string]any) {
			v["NetworkSettings"].(map[string]any)["Ports"].(map[string]any)["5000/tcp"].([]any)[0].(map[string]any)["HostIp"] = "0.0.0.0"
		}},
		{"remote node", "builder.json", func(v map[string]any) { v["Nodes"].([]any)[0].(map[string]any)["Endpoint"] = "tcp://foreign:2375" }},
		{"multiple nodes", "builder.json", func(v map[string]any) { v["Nodes"] = append(v["Nodes"].([]any), v["Nodes"].([]any)[0]) }},
		{"invalid port", localBuildInputsFile, func(v map[string]any) { v["repository"] = "127.0.0.1:99999/pandbox-ci-inputs/42/100/7-0" }},
		{"noncanonical port", localBuildInputsFile, func(v map[string]any) { v["repository"] = "127.0.0.1:00001/pandbox-ci-inputs/42/100/7-0" }},
		{"missing owner", localBuildInputsFile, func(v map[string]any) { delete(v["resource_labels"].(map[string]any), "io.pandbox.resource.owner") }},
		{"foreign fence", localBuildInputsFile, func(v map[string]any) { v["resource_labels"].(map[string]any)["io.pandbox.resource.fence"] = "8:0" }},
		{"arbitrary builder", localBuildInputsFile, func(v map[string]any) { v["builder"] = "other-builder"; v["builder_node"] = "other-builder0" }},
		{"unbound publication", "base-published.json", func(v map[string]any) { v["RepoDigests"] = []any{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, root, _ := inputTransportFixture(t)
			path := filepath.Join(root, tc.file)
			data, _ := os.ReadFile(path)
			var v map[string]any
			if err := json.Unmarshal(data, &v); err != nil {
				t.Fatal(err)
			}
			tc.mutate(v)
			data, _ = json.Marshal(v)
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			_, err := b.LocalBuildContextArguments(t.Context(), "pandbox-build-base:one")
			if err == nil {
				t.Fatal("changed identity/transport accepted")
			}
			reasons := map[string]string{"registry ID": "container_identity_changed", "registry stopped": "container_not_running", "registry cgroup": "cgroup_changed", "registry old memory": "memory_bound_changed", "registry excess memory": "memory_bound_changed", "registry swap": "swap_bound_changed", "registry pids": "pid_bound_changed"}
			if expected := reasons[tc.name]; expected != "" {
				var operation *diagnostics.OperationError
				if !errors.As(err, &operation) || operation.Reason != expected || operation.Duration < 0 {
					t.Fatalf("registry triage lost exact bounded cause: %v", err)
				}
			}
		})
	}
}
