package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
)

type localBuilderMetadata struct {
	Name, Driver string
	Nodes        []struct {
		Name, Endpoint string
		DriverOpts     map[string]string
	}
	Err json.RawMessage
}

func (b BuildxBuilder) ownedBuilderMetadata(ctx context.Context, name string) (localBuilderMetadata, bool, error) {
	// inspect has no --format flag. Native JSON ls skips template node rows
	// and returns one complete builder record per line, including its name.
	output, err := runOwnedInspection(ctx, exec.Command(first(b.DockerBinary, "docker"), "buildx", "ls", "--format", "json"))
	if err != nil {
		return localBuilderMetadata{}, false, errors.New("cannot list private owned builder definitions")
	}
	decoder := json.NewDecoder(bytes.NewReader(output))
	var selected localBuilderMetadata
	found := false
	for {
		var candidate localBuilderMetadata
		if err = decoder.Decode(&candidate); errors.Is(err, io.EOF) {
			break
		}
		if err != nil || candidate.Name == "" {
			return selected, false, errors.New("malformed native builder metadata")
		}
		if candidate.Name != name {
			continue
		}
		if found {
			return selected, false, errors.New("ambiguous native owned builder metadata")
		}
		if len(candidate.Err) > 0 && string(candidate.Err) != "null" {
			var detail string
			if json.Unmarshal(candidate.Err, &detail) != nil || detail != "" {
				return selected, false, errors.New("native owned builder metadata reports an error")
			}
		}
		selected, found = candidate, true
	}
	return selected, found, nil
}

// selectedLocalBuilder checks the actual existing BuildKit resource before
// creating private Buildx client metadata. `buildx create` without --bootstrap
// does not create a new builder container or copy/rewrite Buildx's JSON files.
func (b BuildxBuilder) selectedLocalBuilder(ctx context.Context) (string, *localBuildInputs, error) {
	binding, err := b.localInputTransport()
	if err != nil {
		return "", nil, err
	}
	if binding == nil {
		if b.ManagedBuilder {
			managed, _, err := b.currentManagedBuilder(ctx)
			return managed.name, nil, err
		}
		return first(b.Builder, "default"), nil, nil
	}
	engine, err := b.engineIdentity(ctx)
	if err != nil {
		return "", nil, err
	}
	if engine.EngineID != binding.EngineID || engine.Platform != binding.Platform {
		return "", nil, errors.New("local build input binding targets another Engine or platform")
	}
	for key, value := range binding.ResourceLabels {
		if b.ImageLabels[key] != value {
			return "", nil, errors.New("explicit local builder binding belongs to another workload")
		}
	}
	if err := b.verifyLocalRegistry(ctx, binding); err != nil {
		return "", nil, err
	}
	if err := b.verifyLocalBuilderContainer(ctx, binding); err != nil {
		return "", nil, err
	}
	endpoint, contextName, err := b.localDockerEndpoint(ctx)
	if err != nil {
		return "", nil, err
	}
	if err := b.useLocalBuilder(ctx, binding, endpoint, contextName); err != nil {
		return "", nil, err
	}
	return binding.Builder, binding, nil
}

func (b BuildxBuilder) selectedLocalBuilderWithRecovery(ctx context.Context) (string, *localBuildInputs, error) {
	name, binding, err := b.selectedLocalBuilder(ctx)
	if !errors.Is(err, errManagedBuilderUnavailable) {
		return name, binding, err
	}
	if err := b.recoverManagedBuilder(ctx); err != nil {
		return name, nil, err
	}
	return b.selectedLocalBuilder(ctx)
}

func (b BuildxBuilder) attachLocalBuilder(ctx context.Context, binding *localBuildInputs, endpoint string) error {
	attachArgs := []string{"buildx", "create", "--name", binding.Builder, "--node", binding.BuilderNode, "--driver", "docker-container", "--buildkitd-config", filepath.Join(os.Getenv("DOCKER_CONFIG"), "pandbox-owned-buildkit.toml")}
	keys := make([]string, 0, len(binding.DriverOptions))
	for key := range binding.DriverOptions {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		attachArgs = append(attachArgs, "--driver-opt", key+"="+binding.DriverOptions[key])
	}
	attachArgs = append(attachArgs, endpoint)
	if _, err := runOwnedCommand(ctx, exec.Command(first(b.DockerBinary, "docker"), attachArgs...)); err != nil {
		return errors.New("cannot attach private Buildx metadata to the owned builder")
	}
	return nil
}

func (b BuildxBuilder) useLocalBuilder(ctx context.Context, binding *localBuildInputs, endpoint, contextName string) error {
	builder, found, err := b.ownedBuilderMetadata(ctx, binding.Builder)
	if err != nil {
		return err
	}
	if !found {
		if err := b.attachLocalBuilder(ctx, binding, endpoint); err != nil {
			return err
		}
		builder, found, err = b.ownedBuilderMetadata(ctx, binding.Builder)
	}
	if err != nil || !found || builder.Driver != "docker-container" || len(builder.Nodes) != 1 || builder.Nodes[0].Name != binding.BuilderNode || (builder.Nodes[0].Endpoint != endpoint && (contextName == "" || builder.Nodes[0].Endpoint != contextName)) {
		return errors.New("explicit owned builder does not target the selected Engine endpoint")
	}
	return nil
}
