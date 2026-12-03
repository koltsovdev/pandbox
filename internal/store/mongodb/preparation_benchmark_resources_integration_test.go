//go:build integration

package mongodb

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type preparationDockerObserver struct {
	maximum, samples int
	released         int
	cpu              float64
	memory           int64
	scope            string
}

func (o *preparationDockerObserver) sample(ctx context.Context, owner string, denied *atomic.Int32) error {
	released := make(map[string]bool)
	for ctx.Err() == nil {
		read, cancel := context.WithTimeout(ctx, 4*time.Second)
		out, err := exec.CommandContext(read, "docker", "ps", "-q", "--filter", "label=io.pandbox.tool-owner="+owner, "--filter", "label=io.pandbox.tool-smoke=true").Output()
		ids := strings.Fields(string(out))
		o.maximum = max(o.maximum, len(ids))
		if err == nil && len(ids) > 0 {
			args := append([]string{"stats", "--no-stream", "--format", "{{json .}}"}, ids...)
			stats, statsErr := exec.CommandContext(read, "docker", args...).Output()
			if statsErr == nil {
				cpu, memory := 0.0, int64(0)
				valid := false
				for _, line := range strings.Split(strings.TrimSpace(string(stats)), "\n") {
					var item struct{ CPUPerc, MemUsage string }
					if json.Unmarshal([]byte(line), &item) != nil {
						continue
					}
					percentage, cpuErr := strconv.ParseFloat(strings.TrimSuffix(item.CPUPerc, "%"), 64)
					usage, memoryErr := preparationMemoryBytes(strings.TrimSpace(strings.Split(item.MemUsage, "/")[0]))
					if cpuErr != nil || memoryErr != nil {
						continue
					}
					cpu += percentage
					memory += usage
					valid = true
				}
				if valid {
					o.samples++
					o.cpu = max(o.cpu, cpu)
					o.memory = max(o.memory, memory)
				}
				for _, id := range ids {
					if released[id] || !valid {
						continue
					}
					ready := exec.CommandContext(read, "docker", "exec", id, "test", "-p", preparationBenchmarkBarrier)
					if ready.Run() != nil {
						continue
					}
					if err := releasePreparationBarrier(read, id, denied); err != nil {
						cancel()
						return err
					}
					released[id] = true
					o.released++
				}
			}
		}
		cancel()
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(100 * time.Millisecond):
		}
	}
	return nil
}

func releasePreparationBarrier(ctx context.Context, id string, denied *atomic.Int32) error {
	before := denied.Load()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for denied.Load() <= before {
		select {
		case <-ctx.Done():
			return fmt.Errorf("no competing Mongo admission was denied: %w", ctx.Err())
		case <-ticker.C:
		}
	}
	command := exec.CommandContext(ctx, "docker", "exec", id, "/bin/sh", "-ceu",
		"test -p \"$1\"; printf 'release\\n' > \"$1\"", "pandbox-barrier", preparationBenchmarkBarrier)
	if err := command.Run(); err != nil {
		return fmt.Errorf("release the exact verification container: %w", err)
	}
	return nil
}
func preparationMemoryBytes(value string) (int64, error) {
	for _, unit := range []struct {
		suffix string
		factor float64
	}{{"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}, {"GB", 1e9}, {"MB", 1e6}, {"kB", 1e3}, {"B", 1}} {
		if strings.HasSuffix(value, unit.suffix) {
			number, err := strconv.ParseFloat(strings.TrimSpace(strings.TrimSuffix(value, unit.suffix)), 64)
			return int64(number * unit.factor), err
		}
	}
	return 0, fmt.Errorf("unsupported Docker memory unit")
}

func cleanupPreparationBenchmarkDocker(t *testing.T, owner string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, resource := range []struct {
		list   []string
		remove []string
	}{
		{[]string{"ps", "-aq", "--filter", "label=io.pandbox.tool-owner=" + owner}, []string{"rm", "-f"}},
		{[]string{"image", "ls", "-q", "--no-trunc", "--filter", "label=io.pandbox.artifact-owner=" + owner}, []string{"image", "rm", "-f"}},
	} {
		out, err := exec.CommandContext(ctx, "docker", resource.list...).Output()
		if err != nil {
			t.Errorf("list owned benchmark resources: %v", err)
			continue
		}
		seen := map[string]bool{}
		for _, id := range strings.Fields(string(out)) {
			if seen[id] {
				continue
			}
			seen[id] = true
			if out, err := exec.CommandContext(ctx, "docker", append(resource.remove, id)...).CombinedOutput(); err != nil {
				t.Errorf("cleanup owned benchmark resource: %v %s", err, out)
			}
		}
		remaining, err := exec.CommandContext(ctx, "docker", resource.list...).Output()
		if err != nil || strings.TrimSpace(string(remaining)) != "" {
			t.Errorf("owned benchmark resources remain: %s %v", remaining, err)
		}
	}
	if !t.Failed() {
		t.Log("PANDBOX_PREPARATION_DOCKER_CLEANUP owned_images=removed owned_containers=removed shared_build_cache=preserved")
	}
}
