package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

const (
	managedBuildkitImage  = "moby/buildkit@sha256:de10faf919fc71ba4eb1dd7bd6449566d012b0c9436b1c61bfee21d621b009aa"
	managedBuildkitMemory = 2 << 30
	managedBuildkitPeriod = 100000
	managedBuildkitQuota  = 100000
	managedBuildkitConfig = `[worker.oci]
  enabled = true
  max-parallelism = 1
  gc = true
  reservedSpace = "1GB"
  maxUsedSpace = "8GB"
  minFreeSpace = "4GB"

[worker.containerd]
  enabled = false
`
	// Buildx connects to an existing container without consulting the image
	// option. An invalid image reference makes its implicit Create path fail
	// before any Engine pull or container creation. Pandbox creates the node.
	managedBootstrapImage    = "pandbox-buildkit:managed/by/pandbox"
	managedBuilderOwnerLabel = "io.pandbox.buildkit.owner"
	managedBuilderOwnerEnv   = "PANDBOX_BUILDKIT_OWNER"
	managedBuilderPolicyEnv  = "PANDBOX_BUILDKIT_POLICY"
	managedLockPoll          = 50 * time.Millisecond
	managedReadyPoll         = 150 * time.Millisecond
	managedReadyBudget       = 8 * time.Second
	managedDrainPoll         = 250 * time.Millisecond
	managedDrainBudget       = 18 * time.Second
	managedStopSeconds       = "20"
	managedRecoveryBudget    = 12 * time.Second
	managedRecoveryBackoff   = 10 * time.Second
)

var errManagedBuilderUnavailable = errors.New("managed BuildKit container is unavailable")

type managedBuilderRecovery struct {
	mu         sync.Mutex
	retryAfter time.Time
}

type managedBuilder struct {
	owner, name, node, container, volume, lock, policy, spool string
	resourceLabels                                            map[string]string
}

func (b BuildxBuilder) managedBuilder() (managedBuilder, error) {
	root := os.Getenv("BUILDX_CONFIG")
	if b.BuilderOwner == "" || b.EngineID == "" || !filepath.IsAbs(root) {
		return managedBuilder{}, errors.New("installation, Engine and private Buildx state are required")
	}
	owner := sha256Hex([]byte(b.BuilderOwner + "\x00" + b.EngineID))
	name := "pandbox-preparation-" + owner[:24]
	node := name + "0"
	container := "buildx_buildkit_" + node
	policy := fmt.Sprintf("%s\n%d\n%d\n%d\nbridge\n%s", managedBuildkitImage, managedBuildkitMemory, managedBuildkitPeriod, managedBuildkitQuota, managedBuildkitConfig)
	return managedBuilder{owner: owner, name: name, node: node, container: container, volume: container + "_state",
		lock: filepath.Join(root, name+".lock"), policy: sha256Hex([]byte(policy)),
		spool: filepath.Join(os.TempDir(), name+"-inputs"), resourceLabels: b.ImageLabels}, nil
}

func (b BuildxBuilder) buildxCLI() string { return first(b.DockerBinary, "docker") }

func (m managedBuilder) newSpool() (string, error) {
	if err := os.MkdirAll(m.spool, 0700); err != nil {
		return "", err
	}
	return os.MkdirTemp(m.spool, "prepare-")
}

func (m managedBuilder) acquire(ctx context.Context, mode int) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(m.lock, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	ticker := time.NewTicker(managedLockPoll)
	defer ticker.Stop()
	for {
		err = unix.Flock(int(file.Fd()), mode|unix.LOCK_NB)
		if err == nil {
			return func() { _ = file.Close() }, nil
		}
		if !errors.Is(err, unix.EWOULDBLOCK) {
			_ = file.Close()
			return nil, err
		}
		select {
		case <-ctx.Done():
			_ = file.Close()
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

type managedBuilderContainer struct {
	ID, Name       string
	endpoint       string
	inspectStarted time.Time
	Config         struct {
		Image  string
		Env    []string
		Labels map[string]string
	}
	State struct {
		Running, Restarting, Dead bool
		StartedAt                 string
	}
	HostConfig struct {
		NetworkMode, CgroupnsMode               string
		Memory, MemorySwap, CpuPeriod, CpuQuota int64
		PortBindings                            map[string]json.RawMessage
	}
	Mounts []struct {
		Type, Name, Destination string
		RW                      bool
	}
}

func (c *managedBuilderContainer) usesState(m managedBuilder) bool {
	return len(c.Mounts) == 1 && c.Mounts[0].Type == "volume" && c.Mounts[0].Name == m.volume && c.Mounts[0].Destination == "/var/lib/buildkit" && c.Mounts[0].RW
}

func (c *managedBuilderContainer) environment(key string) string {
	var value string
	seen := false
	for _, entry := range c.Config.Env {
		if name, candidate, found := strings.Cut(entry, "="); found && name == key {
			if seen {
				return ""
			}
			value, seen = candidate, true
		}
	}
	return value
}

func (b BuildxBuilder) inspectManagedContainer(ctx context.Context, m managedBuilder) (*managedBuilderContainer, error) {
	started := time.Now()
	out, err := runOwnedInspection(ctx, exec.Command(b.buildxCLI(), "container", "inspect", "--format", "{{json .}}", m.container))
	if err != nil {
		message := strings.ToLower(strings.TrimSpace(string(out)))
		if strings.HasSuffix(message, "no such container: "+m.container) || strings.HasSuffix(message, "no such object: "+m.container) {
			return nil, nil
		}
		return nil, errors.New("managed BuildKit container identity is unavailable")
	}
	var container managedBuilderContainer
	if json.Unmarshal(out, &container) != nil || len(container.ID) != 64 || !localInputIdentity.MatchString("sha256:"+container.ID) ||
		container.Name != "/"+m.container || container.environment(managedBuilderOwnerEnv) != m.owner || container.Config.Labels[managedBuilderOwnerLabel] != m.owner || !container.usesState(m) ||
		container.State.Dead || container.State.Restarting {
		return nil, errors.New("managed BuildKit container ownership or state cannot be confirmed")
	}
	for key, value := range m.resourceLabels {
		if container.Config.Labels[key] != value {
			return nil, errors.New("managed BuildKit container belongs to another workload")
		}
	}
	container.inspectStarted = started
	return &container, nil
}

func (b BuildxBuilder) verifyManagedVolume(ctx context.Context, m managedBuilder, create bool) error {
	command := func() ([]byte, error) {
		return runOwnedInspection(ctx, exec.Command(b.buildxCLI(), "volume", "inspect", "--format", "{{json .}}", m.volume))
	}
	data, err := command()
	if err != nil && create && strings.HasSuffix(strings.ToLower(strings.TrimSpace(string(data))), "no such volume") {
		labels := maps.Clone(m.resourceLabels)
		if labels == nil {
			labels = make(map[string]string)
		}
		labels[managedBuilderOwnerLabel] = m.owner
		args := []string{"volume", "create", "--driver", "local"}
		for key, value := range labels {
			args = append(args, "--label", key+"="+value)
		}
		if _, createErr := runOwnedCommand(ctx, exec.Command(b.buildxCLI(), append(args, m.volume)...)); createErr != nil {
			return errors.New("cannot create the installation-owned BuildKit state volume")
		}
		data, err = command()
	}
	var volume struct {
		Name, Driver    string
		Labels, Options map[string]string
	}
	if err != nil || json.Unmarshal(data, &volume) != nil || volume.Name != m.volume || volume.Driver != "local" || len(volume.Options) != 0 || volume.Labels[managedBuilderOwnerLabel] != m.owner {
		return errors.New("managed BuildKit cache volume ownership cannot be confirmed")
	}
	for key, value := range m.resourceLabels {
		if volume.Labels[key] != value {
			return errors.New("managed BuildKit state belongs to another workload")
		}
	}
	return nil
}

func (b BuildxBuilder) verifyManagedContainer(ctx context.Context, m managedBuilder, container *managedBuilderContainer, swap bool) error {
	if container == nil || !container.State.Running {
		return errManagedBuilderUnavailable
	}
	if err := validateManagedContainerPolicy(m, container, swap); err != nil {
		return err
	}
	out, err := runOwnedInspection(ctx, exec.Command(b.buildxCLI(), "exec", container.ID, "cat", "/etc/buildkit/buildkitd.toml"))
	if err != nil || !managedBuildkitConfigMatches(string(out)) {
		return errors.New("managed BuildKit OCI worker configuration cannot be confirmed")
	}
	return nil
}

func validateManagedContainerPolicy(m managedBuilder, container *managedBuilderContainer, swap bool) error {
	if container.environment(managedBuilderPolicyEnv) != m.policy || container.Config.Image != managedBuildkitImage ||
		container.HostConfig.NetworkMode != "bridge" || container.HostConfig.CgroupnsMode != "private" || len(container.HostConfig.PortBindings) != 0 ||
		container.HostConfig.Memory != managedBuildkitMemory || (swap && container.HostConfig.MemorySwap != managedBuildkitMemory) ||
		container.HostConfig.CpuPeriod != managedBuildkitPeriod || container.HostConfig.CpuQuota != managedBuildkitQuota {
		return errors.New("managed BuildKit policy or resource controls differ from this release")
	}
	return nil
}

func managedBuildkitConfigMatches(config string) bool {
	// Buildx's TOML writer can emit an empty parent table and reorder keys.
	normalize := func(config string) []string {
		var lines []string
		section := ""
		for _, line := range strings.Split(config, "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			if strings.HasPrefix(line, "[") {
				section = line
				if line != "[worker]" {
					lines = append(lines, line)
				}
				continue
			}
			lines = append(lines, section+" "+line)
		}
		sort.Strings(lines)
		return lines
	}
	return strings.Join(normalize(config), "\n") == strings.Join(normalize(managedBuildkitConfig), "\n")
}

func (m managedBuilder) driverOptions() map[string]string {
	return map[string]string{
		"image": managedBootstrapImage, "network": "bridge", "restart-policy": "no",
		"cpu-period": strconv.Itoa(managedBuildkitPeriod), "cpu-quota": strconv.Itoa(managedBuildkitQuota),
		"memory": strconv.Itoa(managedBuildkitMemory), "memory-swap": strconv.Itoa(managedBuildkitMemory),
		"env." + managedBuilderOwnerEnv: m.owner, "env." + managedBuilderPolicyEnv: m.policy,
	}
}

func (b BuildxBuilder) verifyManagedDefinition(ctx context.Context, m managedBuilder, endpoint, contextName string, currentPolicy bool) (bool, error) {
	meta, found, err := b.ownedBuilderMetadata(ctx, m.name)
	if err != nil || !found {
		return found, err
	}
	if meta.Driver != "docker-container" || len(meta.Nodes) != 1 || meta.Nodes[0].Name != m.node ||
		(meta.Nodes[0].Endpoint != endpoint && (contextName == "" || contextName != meta.Nodes[0].Endpoint)) {
		return false, errors.New("managed Buildx definition targets another driver, node or Engine endpoint")
	}
	if currentPolicy && !maps.Equal(meta.Nodes[0].DriverOpts, m.driverOptions()) {
		return false, errors.New("managed Buildx definition does not carry this release's resource controls")
	}
	return true, nil
}

func (b BuildxBuilder) setupManagedDefinition(ctx context.Context, m managedBuilder, endpoint string) error {
	file, err := os.CreateTemp(filepath.Dir(m.lock), "pandbox-buildkit-*.toml")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeErr := file.WriteString(managedBuildkitConfig)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return err
	}
	options := m.driverOptions()
	keys := make([]string, 0, len(options))
	for key := range options {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	args := []string{"buildx", "create", "--name", m.name, "--node", m.node, "--driver", "docker-container", "--buildkitd-config", file.Name()}
	for _, key := range keys {
		args = append(args, "--driver-opt", key+"="+options[key])
	}
	if _, err := runOwnedCommand(ctx, exec.Command(b.buildxCLI(), append(args, endpoint)...)); err != nil {
		return errors.New("cannot create the installation-owned Buildx definition")
	}
	return nil
}

// createManagedContainer gives the driver its usual named state mount and
// control socket. Creating it here records ownership at the Engine boundary.
func (b BuildxBuilder) createManagedContainer(ctx context.Context, m managedBuilder) (*managedBuilderContainer, error) {
	out, err := runOwnedInspection(ctx, exec.Command(b.buildxCLI(), "image", "inspect", "--format", "{{.Id}}", managedBuildkitImage))
	if err != nil || !localInputIdentity.MatchString(strings.TrimSpace(string(out))) {
		return nil, errors.New("pinned BuildKit image is missing from the selected Engine; prepare the release before starting the worker")
	}
	args := []string{"container", "create", "--name", m.container, "--pull=never", "--privileged", "--init", "--cgroupns=private",
		"--network=bridge", "--restart=no", "--volume", m.volume + ":/var/lib/buildkit",
		"--memory", strconv.Itoa(managedBuildkitMemory), "--memory-swap", strconv.Itoa(managedBuildkitMemory),
		"--cpu-period", strconv.Itoa(managedBuildkitPeriod), "--cpu-quota", strconv.Itoa(managedBuildkitQuota),
		"--log-driver=local", "--log-opt", "max-size=8m", "--log-opt", "max-file=2",
		"--env", managedBuilderOwnerEnv + "=" + m.owner, "--env", managedBuilderPolicyEnv + "=" + m.policy,
		"--label", managedBuilderOwnerLabel + "=" + m.owner}
	for key, value := range m.resourceLabels {
		args = append(args, "--label", key+"="+value)
	}
	args = append(args, managedBuildkitImage, "--config", "/etc/buildkit/buildkitd.toml")
	out, err = runOwnedInspection(ctx, exec.Command(b.buildxCLI(), args...))
	id := strings.TrimSpace(string(out))
	if err != nil || !localInputIdentity.MatchString("sha256:"+id) {
		return nil, errors.New("managed BuildKit container creation is unconfirmed")
	}
	container, err := b.inspectManagedContainer(ctx, m)
	if err != nil || container == nil || container.ID != id {
		return nil, errors.New("could not confirm the exact managed BuildKit container after creation")
	}
	return container, nil
}

func (b BuildxBuilder) startManagedContainer(ctx context.Context, container *managedBuilderContainer) error {
	// A stopped container may be left by an interrupted creation. It owns its
	// state volume and need only receive the same release config before start.
	root, err := os.MkdirTemp("", "pandbox-buildkit-config-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(root)
	dir := filepath.Join(root, "buildkit")
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "buildkitd.toml"), []byte(managedBuildkitConfig), 0600); err != nil {
		return err
	}
	if _, err := runOwnedCommand(ctx, exec.Command(b.buildxCLI(), "cp", dir, container.ID+":/etc/")); err != nil {
		return errors.New("cannot apply BuildKit configuration to the exact stopped container")
	}
	if _, err := runOwnedCommand(ctx, exec.Command(b.buildxCLI(), "container", "start", container.ID)); err != nil {
		return errors.New("cannot start the exact managed BuildKit container")
	}
	return nil
}

func (b BuildxBuilder) waitManagedContainer(ctx context.Context, id string) error {
	ready, cancel := context.WithTimeout(ctx, managedReadyBudget)
	defer cancel()
	for {
		if _, err := runOwnedCommand(ready, exec.Command(b.buildxCLI(), "exec", id, "buildctl", "debug", "workers")); err == nil {
			return nil
		}
		select {
		case <-ready.Done():
			return errors.New("managed BuildKit worker is not ready")
		case <-time.After(managedReadyPoll):
		}
	}
}

func (b BuildxBuilder) waitManagedDrain(ctx context.Context, name string) error {
	for {
		out, err := runOwnedInspection(ctx, exec.Command(b.buildxCLI(), "buildx", "history", "ls", "--builder", name, "--filter", "status=running", "--format", "{{.Ref}}"))
		if ctx.Err() != nil {
			return fmt.Errorf("previous managed BuildKit policy did not drain: %w", ctx.Err())
		}
		if err != nil {
			return errors.New("cannot confirm drain of the previous managed BuildKit policy")
		}
		if len(strings.TrimSpace(string(out))) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("previous managed BuildKit policy did not drain: %w", ctx.Err())
		case <-time.After(managedDrainPoll):
		}
	}
}

// InitializeManagedBuilder runs before the worker admits preparation work.
// The installation lock also covers dispatched Solves in another worker.
func (b *BuildxBuilder) InitializeManagedBuilder(ctx context.Context) error {
	if err := b.initializeManagedBuilder(ctx); err != nil {
		return err
	}
	if b.ManagedBuilder && b.managedRecovery == nil {
		b.managedRecovery = &managedBuilderRecovery{}
	}
	return nil
}

func (b BuildxBuilder) initializeManagedBuilder(ctx context.Context) error {
	if !b.ManagedBuilder {
		return nil
	}
	binding, err := b.localInputTransport()
	if err != nil || binding != nil {
		return err
	}
	m, err := b.managedBuilder()
	if err != nil {
		return err
	}
	if err := verifyWritableDirectory(filepath.Dir(m.lock)); err != nil {
		return fmt.Errorf("prepare private Buildx state: %w", err)
	}
	release, err := m.acquire(ctx, unix.LOCK_EX)
	if err != nil {
		return err
	}
	defer release()
	engine, err := b.inspectLocalEngine(ctx)
	if err != nil {
		return err
	}
	if engine.CgroupVersion != "2" || (engine.Platform != "linux/amd64" && engine.Platform != "linux/arm64") {
		return errors.New("managed BuildKit requires a supported native Linux Engine with cgroup v2")
	}
	// Every live exporter holds this lock. Files left by a stopped client
	// cannot serve an abandoned session after the worker restarts.
	if err := os.RemoveAll(m.spool); err != nil {
		return fmt.Errorf("clear the installation's interrupted OCI input spools: %w", err)
	}
	endpoint, name, err := b.localDockerEndpoint(ctx)
	if err != nil {
		return err
	}
	container, err := b.inspectManagedContainer(ctx, m)
	if err != nil {
		return err
	}
	if err := b.verifyManagedVolume(ctx, m, container == nil); err != nil {
		return err
	}
	policyChanged, err := managedPolicyChanged(m, container, engine.SwapLimit)
	if err != nil {
		return err
	}
	found, err := b.verifyManagedDefinition(ctx, m, endpoint, name, container != nil && !policyChanged)
	if err != nil {
		return err
	}
	if policyChanged {
		if err := b.retireManagedPolicy(ctx, m, container, found); err != nil {
			return err
		}
		container = nil
	}
	return b.attachManagedContainer(ctx, m, container, endpoint, name, found, engine.SwapLimit)
}

func managedPolicyChanged(m managedBuilder, container *managedBuilderContainer, swap bool) (bool, error) {
	if container == nil {
		return false, nil
	}
	policy := container.environment(managedBuilderPolicyEnv)
	if !localInputIdentity.MatchString("sha256:" + policy) {
		return false, errors.New("prior managed BuildKit policy cannot be confirmed")
	}
	if policy != m.policy {
		return true, nil
	}
	return false, validateManagedContainerPolicy(m, container, swap)
}

func (b BuildxBuilder) retireManagedPolicy(ctx context.Context, m managedBuilder, container *managedBuilderContainer, defined bool) error {
	if container.State.Running {
		// The exclusive lock fences our clients. Check BuildKit's own active
		// records too so a canceled CLI cannot authorize removing a live Solve.
		if !defined {
			return errors.New("cannot confirm drain of the previous managed BuildKit policy")
		}
		drain, cancel := context.WithTimeout(ctx, managedDrainBudget)
		err := b.waitManagedDrain(drain, m.name)
		cancel()
		if err != nil {
			return err
		}
		if _, err := runOwnedCommand(ctx, exec.Command(b.buildxCLI(), "container", "stop", "--time", managedStopSeconds, container.ID)); err != nil {
			return errors.New("cannot confirm the previous BuildKit container stopped")
		}
	}
	if _, err := runOwnedCommand(ctx, exec.Command(b.buildxCLI(), "container", "rm", container.ID)); err != nil {
		return errors.New("cannot remove the exact previous BuildKit container")
	}
	return nil
}

func (b BuildxBuilder) attachManagedContainer(ctx context.Context, m managedBuilder, container *managedBuilderContainer, endpoint, name string, found, swap bool) error {
	if container == nil && found {
		if _, err := runOwnedCommand(ctx, exec.Command(b.buildxCLI(), "buildx", "rm", "--keep-daemon", "--keep-state", m.name)); err != nil {
			return errors.New("cannot refresh the existing private Buildx definition")
		}
		found = false
	}
	if !found {
		if err := b.setupManagedDefinition(ctx, m, endpoint); err != nil {
			return err
		}
	}
	if container == nil {
		var err error
		container, err = b.createManagedContainer(ctx, m)
		if err != nil {
			return err
		}
	}
	if !container.State.Running {
		if err := b.startManagedContainer(ctx, container); err != nil {
			return err
		}
	}
	if err := b.waitManagedContainer(ctx, container.ID); err != nil {
		return err
	}
	current, err := b.inspectManagedContainer(ctx, m)
	if err != nil {
		return err
	}
	if current == nil || current.ID != container.ID {
		return errors.New("managed BuildKit container changed during reattachment")
	}
	if found, err := b.verifyManagedDefinition(ctx, m, endpoint, name, true); err != nil || !found {
		return errors.New("current managed Buildx definition could not be verified")
	}
	return b.verifyManagedContainer(ctx, m, current, swap)
}

func (b BuildxBuilder) lockManagedSolve(ctx context.Context) (managedBuilder, *managedBuilderContainer, func(), error) {
	m, container, unlock, err := b.tryLockManagedSolve(ctx)
	if !errors.Is(err, errManagedBuilderUnavailable) {
		return m, container, unlock, err
	}
	// A missing node is repaired before dispatch. tryLockManagedSolve released
	// the shared lock, so initialization can take the exclusive lock.
	if err := b.recoverManagedBuilder(ctx); err != nil {
		return m, nil, nil, err
	}
	return b.tryLockManagedSolve(ctx)
}

func (b BuildxBuilder) tryLockManagedSolve(ctx context.Context) (managedBuilder, *managedBuilderContainer, func(), error) {
	m, err := b.managedBuilder()
	if err != nil {
		return m, nil, nil, err
	}
	unlock, err := m.acquire(ctx, unix.LOCK_SH)
	if err != nil {
		return m, nil, nil, err
	}
	m, container, err := b.currentManagedBuilder(ctx)
	if err != nil {
		unlock()
		return m, nil, nil, err
	}
	return m, container, unlock, nil
}

func (b BuildxBuilder) currentManagedBuilder(ctx context.Context) (managedBuilder, *managedBuilderContainer, error) {
	m, container, engine, err := b.managedContainer(ctx)
	if err != nil {
		return m, nil, err
	}
	if container == nil || !container.State.Running {
		return m, nil, errManagedBuilderUnavailable
	}
	if err := b.verifyRunningManagedBuilder(ctx, m, container, engine.SwapLimit); err != nil {
		return m, nil, err
	}
	return m, container, nil
}

func (b BuildxBuilder) managedContainer(ctx context.Context) (managedBuilder, *managedBuilderContainer, localEngineDetails, error) {
	m, err := b.managedBuilder()
	if err != nil {
		return m, nil, localEngineDetails{}, err
	}
	engine, err := b.inspectLocalEngine(ctx)
	if err != nil {
		return m, nil, engine, err
	}
	container, err := b.inspectManagedContainer(ctx, m)
	return m, container, engine, err
}

func (b BuildxBuilder) verifyRunningManagedBuilder(ctx context.Context, m managedBuilder, container *managedBuilderContainer, swap bool) error {
	endpoint, name, err := b.localDockerEndpoint(ctx)
	if err != nil {
		return err
	}
	if found, err := b.verifyManagedDefinition(ctx, m, endpoint, name, true); err != nil || !found {
		return errors.New("verified managed Buildx definition is unavailable")
	}
	if err := b.verifyManagedVolume(ctx, m, false); err != nil {
		return err
	}
	container.endpoint = endpoint
	return b.verifyManagedContainer(ctx, m, container, swap)
}

func (b BuildxBuilder) recoverManagedBuilder(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	recovery := b.managedRecovery
	if recovery == nil || !recovery.mu.TryLock() {
		return errManagedBuilderUnavailable
	}
	defer recovery.mu.Unlock()
	if time.Now().Before(recovery.retryAfter) {
		return fmt.Errorf("managed BuildKit recovery is backing off: %w", errManagedBuilderUnavailable)
	}
	defer func() { recovery.retryAfter = time.Now().Add(managedRecoveryBackoff) }()
	bounded, cancel := context.WithTimeout(ctx, managedRecoveryBudget)
	defer cancel()
	if err := b.initializeManagedBuilder(bounded); err != nil {
		return fmt.Errorf("recover managed BuildKit: %w", errors.Join(errManagedBuilderUnavailable, err))
	}
	return nil
}
