package tools

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
)

func (b BuildxBuilder) verifyLocalBuilderContainer(ctx context.Context, binding *localBuildInputs) error {
	binary := first(b.DockerBinary, "docker")
	output, err := runOwnedInspection(ctx, exec.Command(binary, "container", "inspect", "--format", "{{json .}}", "buildx_buildkit_"+binding.BuilderNode))
	if err != nil {
		return errors.New("explicit owned BuildKit container is unavailable")
	}
	var container struct {
		ID         string `json:"Id"`
		State      struct{ Running bool }
		HostConfig struct {
			CgroupParent, NetworkMode, CpusetCpus, CpusetMems  string
			Memory, MemorySwap, CpuPeriod, CpuQuota, CpuShares int64
		}
		Config struct{ Labels map[string]string }
	}
	if json.Unmarshal(output, &container) != nil || container.ID != binding.BuilderContainerID || !container.State.Running || container.HostConfig.CgroupParent != binding.CgroupParent || container.HostConfig.NetworkMode != "host" {
		return errors.New("owned BuildKit identity, cgroup or network changed")
	}
	if container.HostConfig.Memory <= 0 || binding.DriverOptions["memory"] != strconv.FormatInt(container.HostConfig.Memory, 10) || binding.DriverOptions["memory-swap"] != strconv.FormatInt(container.HostConfig.MemorySwap, 10) || binding.DriverOptions["cpu-period"] != strconv.FormatInt(container.HostConfig.CpuPeriod, 10) || binding.DriverOptions["cpu-quota"] != strconv.FormatInt(container.HostConfig.CpuQuota, 10) {
		return errors.New("owned BuildKit resource options changed")
	}
	for key, observed := range map[string]string{"cpu-shares": strconv.FormatInt(container.HostConfig.CpuShares, 10), "cpuset-cpus": container.HostConfig.CpusetCpus, "cpuset-mems": container.HostConfig.CpusetMems} {
		if value, exists := binding.DriverOptions[key]; exists && value != observed {
			return errors.New("owned BuildKit scheduling options changed")
		}
	}
	for key, value := range binding.BuilderLabels {
		if container.Config.Labels[key] != value {
			return errors.New("explicit BuildKit container labels changed")
		}
	}
	return nil
}

func (b BuildxBuilder) localDockerEndpoint(ctx context.Context) (string, string, error) {
	binary := first(b.DockerBinary, "docker")
	endpoint := os.Getenv("DOCKER_HOST")
	contextName := os.Getenv("DOCKER_CONTEXT")
	if contextName != "" || endpoint == "" {
		args := []string{"context", "inspect"}
		if contextName != "" {
			args = append(args, contextName)
		}
		args = append(args, "--format", `{{(index .Endpoints "docker").Host}}`)
		output, err := runOwnedCommand(ctx, exec.Command(binary, args...))
		if err != nil {
			return "", "", errors.New("selected Docker endpoint cannot be established")
		}
		endpoint = strings.TrimSpace(string(output))
	}
	if !strings.HasPrefix(endpoint, "unix:///") || strings.ContainsAny(endpoint, "\r\n\x00") {
		return "", "", errors.New("explicit owned builder requires the selected local Unix Engine endpoint")
	}
	return endpoint, contextName, nil
}
