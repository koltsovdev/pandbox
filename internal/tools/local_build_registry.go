package tools

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/koltsovdev/pandbox/internal/diagnostics"
	"os/exec"
	"strings"
	"time"
)

func (b BuildxBuilder) verifyLocalRegistry(ctx context.Context, binding *localBuildInputs) error {
	binary := first(b.DockerBinary, "docker")
	registryStarted := time.Now()
	registryOutput, registryErr := runOwnedInspection(ctx, exec.Command(binary, "container", "inspect", "--format", "{{json .}}", binding.RegistryContainerName))
	var registry struct {
		ID         string `json:"Id"`
		State      struct{ Running bool }
		Config     struct{ Labels map[string]string }
		HostConfig struct {
			CgroupParent                  string
			Memory, MemorySwap, PidsLimit int64
		}
		NetworkSettings struct {
			Ports map[string][]struct {
				HostIP   string `json:"HostIp"`
				HostPort string
			}
		}
	}
	// Keep unknown transport and malformed observations distinct from a real
	// identity/policy mismatch; never include raw Docker output in diagnostics.
	reason := ""
	switch {
	case registryErr != nil:
		reason = "inspect_unavailable"
	case json.Unmarshal(registryOutput, &registry) != nil:
		reason = "inspect_invalid"
	case registry.ID != binding.RegistryContainerID:
		reason = "container_identity_changed"
	case !registry.State.Running:
		reason = "container_not_running"
	case registry.HostConfig.CgroupParent != binding.CgroupParent:
		reason = "cgroup_changed"
	case registry.HostConfig.Memory != binding.RegistryMemoryBytes:
		reason = "memory_bound_changed"
	case registry.HostConfig.MemorySwap != binding.RegistryMemoryBytes:
		reason = "swap_bound_changed"
	case registry.HostConfig.PidsLimit != binding.RegistryPidsLimit:
		reason = "pid_bound_changed"
	}
	if reason != "" {
		return diagnostics.At("local_registry_observation", reason, registryStarted, errors.New("local build registry identity, cgroup or bound changed"))
	}

	for key, value := range binding.ResourceLabels {
		if registry.Config.Labels[key] != value {
			return errors.New("local build registry has foreign ownership")
		}
	}
	ports := registry.NetworkSettings.Ports["5000/tcp"]
	if len(ports) != 1 || ports[0].HostIP != "127.0.0.1" || "127.0.0.1:"+ports[0].HostPort != strings.SplitN(binding.Repository, "/", 2)[0] {
		return errors.New("local build registry is not bound to its exact loopback port")
	}
	return nil
}
