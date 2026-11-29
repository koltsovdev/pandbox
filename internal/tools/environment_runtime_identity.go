package tools

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/koltsovdev/pandbox/internal/artifact"
	"golang.org/x/sys/unix"
)

const (
	workspaceRuntimeProbeTimeout       = 40 * time.Second
	workspaceRuntimeEngineTimeout      = 5 * time.Second
	workspaceRuntimeSaveReserve        = 10 * time.Second
	workspaceRuntimeRetryDelay         = time.Minute
	workspaceRuntimeFallbackDelay      = 5 * time.Minute
	workspaceRuntimeAttemptLimit       = 3
	workspaceRuntimeTarLimit           = 256 << 20
	workspaceRuntimeEntryLimit         = 32768
	workspacePresenceLifetime          = time.Minute
	workspaceRuntimeEngineUnavailable  = "runtime_engine_unavailable"
	workspaceRuntimeAliasCleanupFailed = "runtime_alias_cleanup_failed"
)

var errWorkspaceRuntimeUnmeasurable = errors.New("workspace runtime cannot be measured")

type workspaceRuntimeKey struct{ engine, platform, base string }

type workspaceRuntimeAttemptKey struct {
	base                 workspaceRuntimeKey
	engineLookup         string
	image                artifact.Ref
	verificationRevision int64
}

type workspacePresenceKey struct {
	worker, base, identity string
	ref                    artifact.Ref
	verificationRevision   int64
}

type workspaceRuntimeAttempt struct {
	done         chan struct{}
	identity     string
	attempts     int
	retryAt      time.Time
	fallback     string
	unmeasurable bool
}

type workspaceRuntimeObservation struct {
	identity, engine string
	outcome, reason  string
	attempts         int
}

type workspaceRuntimeRequest struct {
	platform, base, worker string
	now                    func() time.Time
}

var workspaceRuntimeCache = struct {
	sync.Mutex
	attempts          map[workspaceRuntimeAttemptKey]*workspaceRuntimeAttempt
	presence          map[workspacePresenceKey]time.Time
	nextPresenceSweep time.Time
}{
	attempts: make(map[workspaceRuntimeAttemptKey]*workspaceRuntimeAttempt),
	presence: make(map[workspacePresenceKey]time.Time),
}

func (key workspacePresenceKey) confirmed(now time.Time) bool {
	workspaceRuntimeCache.Lock()
	defer workspaceRuntimeCache.Unlock()
	return now.Before(workspaceRuntimeCache.presence[key])
}

func (key workspacePresenceKey) remember(now time.Time) {
	workspaceRuntimeCache.Lock()
	defer workspaceRuntimeCache.Unlock()
	if !now.Before(workspaceRuntimeCache.nextPresenceSweep) {
		maps.DeleteFunc(workspaceRuntimeCache.presence, func(_ workspacePresenceKey, until time.Time) bool {
			return !now.Before(until)
		})
		workspaceRuntimeCache.nextPresenceSweep = now.Add(workspacePresenceLifetime)
	}
	workspaceRuntimeCache.presence[key] = now.Add(workspacePresenceLifetime)
}

func (b BuildxBuilder) workspaceRuntimeIdentity(parent, ctx context.Context, request workspaceRuntimeRequest) (workspaceRuntimeObservation, error) {
	if err := parent.Err(); err != nil {
		return workspaceRuntimeObservation{}, err
	}
	if !immutableDependencyID.MatchString(request.base) {
		return workspaceRuntimeObservation{outcome: "fallback", reason: "runtime_base_not_immutable"}, nil
	}
	var engine artifact.LocalImage
	lookup := func() (string, string, bool) {
		engineCtx, stop := context.WithTimeout(ctx, workspaceRuntimeEngineTimeout)
		defer stop()
		var err error
		engine, err = b.engineIdentity(engineCtx)
		if err == nil {
			return "", "", false // Do not cache a successful Engine lookup.
		}
		var classified *ClassifiedError
		permanent := errors.As(err, &classified) && classified.Class == FailureConfiguration
		return "", workspaceRuntimeEngineUnavailable, permanent
	}
	if request.worker != "" {
		// The running worker uses a fixed Docker endpoint. Share a failed
		// lookup across its reuse candidates until we can try the Engine again.
		observation, err := observeWorkspaceRuntime(parent, ctx, workspaceRuntimeAttemptKey{engineLookup: request.worker}, request.now, lookup)
		if err != nil || observation.outcome != "" {
			return observation, err
		}
	} else {
		_, reason, _ := lookup()
		if err := parent.Err(); err != nil {
			return workspaceRuntimeObservation{}, err
		}
		if reason != "" {
			return workspaceRuntimeObservation{outcome: "fallback", reason: reason}, nil
		}
	}
	if engine.Platform != request.platform {
		return workspaceRuntimeObservation{outcome: "fallback", reason: "runtime_platform_not_native", engine: engine.EngineID}, nil
	}
	key := workspaceRuntimeKey{engine.EngineID, request.platform, request.base}
	return cachedWorkspaceRuntimeIdentity(parent, ctx, key, request.now, func() (string, error) {
		return b.probeWorkspaceRuntime(ctx, request.platform, request.base)
	})
}

func cachedWorkspaceRuntimeIdentity(parent, ctx context.Context, key workspaceRuntimeKey, now func() time.Time, probe func() (string, error)) (workspaceRuntimeObservation, error) {
	result, err := observeWorkspaceRuntime(parent, ctx, workspaceRuntimeAttemptKey{base: key}, now, func() (string, string, bool) {
		identity, probeErr := probe()
		reason, permanent := workspaceRuntimeProbeFailure(probeErr)
		return identity, reason, permanent
	})
	result.engine = key.engine
	return result, err
}

// observeWorkspaceRuntime serializes each measurement independently. Only an
// actual failure consumes an attempt. The existing pause also applies after
// fallback, so a later successful measurement can clear an exhausted budget.
func observeWorkspaceRuntime(parent, ctx context.Context, key workspaceRuntimeAttemptKey, now func() time.Time, measure func() (identity, reason string, permanent bool)) (workspaceRuntimeObservation, error) {
	var current *workspaceRuntimeAttempt
	var attempts int
	for {
		if err := parent.Err(); err != nil {
			return workspaceRuntimeObservation{}, err
		}
		if ctx.Err() != nil {
			return workspaceRuntimeObservation{outcome: "deferred"}, nil
		}
		workspaceRuntimeCache.Lock()
		current = workspaceRuntimeCache.attempts[key]
		if current == nil {
			attempts = 0
			break
		}
		attempts = current.attempts
		switch {
		case current.identity != "":
			workspaceRuntimeCache.Unlock()
			return workspaceRuntimeObservation{identity: current.identity}, nil
		case current.fallback != "" && (current.done != nil || current.unmeasurable || now().Before(current.retryAt)):
			workspaceRuntimeCache.Unlock()
			return workspaceRuntimeObservation{outcome: "fallback", attempts: attempts}, nil
		case current.done != nil:
			done := current.done
			workspaceRuntimeCache.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return workspaceRuntimeObservation{outcome: "deferred", attempts: attempts}, parent.Err()
			}
		case now().Before(current.retryAt):
			workspaceRuntimeCache.Unlock()
			return workspaceRuntimeObservation{outcome: "deferred", attempts: attempts}, nil
		}
		break
	}
	done := make(chan struct{})
	active := &workspaceRuntimeAttempt{done: done, attempts: attempts}
	if current != nil {
		active.fallback = current.fallback
	}
	workspaceRuntimeCache.attempts[key] = active
	workspaceRuntimeCache.Unlock()

	identity, reason, permanent := measure()

	workspaceRuntimeCache.Lock()
	defer workspaceRuntimeCache.Unlock()
	defer close(done)
	if err := parent.Err(); err != nil {
		if current == nil {
			delete(workspaceRuntimeCache.attempts, key)
		} else {
			workspaceRuntimeCache.attempts[key] = current
		}
		return workspaceRuntimeObservation{}, err
	}
	if reason == "" {
		if identity == "" {
			delete(workspaceRuntimeCache.attempts, key)
		} else {
			workspaceRuntimeCache.attempts[key] = &workspaceRuntimeAttempt{identity: identity}
		}
		return workspaceRuntimeObservation{identity: identity}, nil
	}
	attempts = min(attempts+1, workspaceRuntimeAttemptLimit)
	pause := workspaceRuntimeRetryDelay
	next := &workspaceRuntimeAttempt{attempts: attempts}
	result := workspaceRuntimeObservation{outcome: "deferred", reason: reason, attempts: attempts}
	if permanent || attempts >= workspaceRuntimeAttemptLimit || (current != nil && current.fallback != "") {
		next.fallback = reason
		next.unmeasurable = key.base != (workspaceRuntimeKey{}) && reason == "runtime_unmeasurable"
		if key.base != (workspaceRuntimeKey{}) {
			pause = workspaceRuntimeFallbackDelay
		}
		result.outcome = "fallback"
	}
	next.retryAt = now().Add(pause)
	workspaceRuntimeCache.attempts[key] = next
	return result, nil
}

func workspaceRuntimeProbeFailure(err error) (reason string, permanent bool) {
	var classified *ClassifiedError
	errors.As(err, &classified)
	switch {
	case err == nil:
		return "", false
	case errors.Is(err, errWorkspaceRuntimeUnmeasurable):
		return "runtime_unmeasurable", true
	case classified != nil && classified.Code == "buildx_driver_unsupported":
		return "buildx_driver_unsupported", true
	case classified != nil && classified.Code == workspaceRuntimeAliasCleanupFailed:
		return workspaceRuntimeAliasCleanupFailed, false
	case errors.Is(err, context.DeadlineExceeded):
		return "runtime_probe_timeout", false
	default:
		return "runtime_probe_failed", false
	}
}

func (b BuildxBuilder) probeWorkspaceRuntime(ctx context.Context, platform, base string) (string, error) {
	docker := first(b.DockerBinary, "docker")
	builder, binding, err := b.selectedLocalBuilderWithRecovery(ctx)
	if err != nil {
		return "", err
	}
	if binding == nil && !b.ManagedBuilder {
		// Buildx can fall back to a container driver when the embedded
		// driver is unavailable. Only the embedded driver sees Engine tags.
		output, err := runOwnedCommand(ctx, exec.Command(docker, "buildx", "inspect", builder))
		if err != nil {
			return "", fmt.Errorf("inspect workspace runtime builder: %w", err)
		}
		if buildxDriver(output) != "docker" {
			return "", &ClassifiedError{Class: FailureConfiguration, Code: "buildx_driver_unsupported", Stage: "builder_preflight", Message: "Buildx docker driver is required"}
		}
	}
	image, err := b.inspectBuildInput(ctx, base)
	if err != nil {
		return "", err
	}
	if image.ID != base || image.Os+"/"+image.Architecture != platform {
		return "", errors.New("frozen workspace base image or platform changed")
	}
	metadata, err := workspaceBaseMetadata(ctx, docker, base)
	if err != nil {
		return "", err
	}
	// Reuse the installation's probe alias across base changes, so the next
	// probe can retire it if the worker stopped before cleanup.
	owner := b.OwnerScope
	if binding != nil {
		owner = first(binding.ResourceLabels["io.pandbox.resource.owner"], owner)
	}
	stateDir := strings.TrimSpace(os.Getenv("BUILDX_CONFIG"))
	if owner == "" || stateDir == "" {
		return "", errors.New("workspace runtime probe owner or Buildx state unavailable")
	}
	ownerKey := sha256Hex([]byte(owner + "\x00" + platform))
	// The deployment mounts the same Buildx state for workers of this owner.
	// Keep the file so contenders always lock the same inode, including after a crash.
	lock, err := os.OpenFile(filepath.Join(stateDir, "pandbox-runtime-"+ownerKey+".lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return "", err
	}
	defer lock.Close()
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return "", err
	}
	alias := "pandbox-runtime-base:owner-" + ownerKey
	if err := removeWorkspaceRuntimeAlias(ctx, docker, alias); err != nil {
		return "", err
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := removeWorkspaceRuntimeAlias(cleanup, docker, alias); err != nil {
			slog.WarnContext(cleanup, "Workspace runtime alias cleanup failed", "event", "workspace_runtime_alias_cleanup",
				"reason_code", workspaceRuntimeAliasCleanupFailed, "failure_class", string(FailureInfrastructure))
		}
	}()
	if output, err := runOwnedCommand(ctx, exec.Command(docker, "image", "tag", base, alias)); err != nil {
		return "", fmt.Errorf("alias frozen workspace runtime: %w: %s", err, boundedCommandOutput(output))
	}
	// The measurement must see the base's actual metadata even if the builder
	// would consider an earlier COPY result equivalent for its layer cache.
	args := []string{"buildx", "build", "--builder", builder, "--no-cache", "--progress=plain", "--platform", platform,
		"--build-arg", "BASE_IMAGE=" + alias, "--output", "type=tar,dest=-"}
	var managedID string
	switch {
	case binding != nil:
		argument, err := b.localBuildContext(ctx, binding, alias)
		if err != nil {
			return "", err
		}
		args = append(args, "--build-context", argument)
	case b.ManagedBuilder:
		m, current, unlock, err := b.lockManagedSolve(ctx)
		if err != nil {
			return "", err
		}
		defer unlock()
		if m.name != builder {
			return "", errors.New("managed BuildKit changed before runtime measurement")
		}
		managedID = current.ID
		spool, err := m.newSpool()
		if err != nil {
			return "", err
		}
		defer os.RemoveAll(spool)
		argument, err := b.localOCIContext(ctx, spool, alias, base, platform)
		if err != nil {
			return "", err
		}
		args = append(args, "--build-context", argument)
	}
	command := exec.Command(docker, append(args, "-")...)
	command.Stdin = strings.NewReader("ARG BASE_IMAGE\n" + workspaceRuntimeStage + "FROM scratch\n" + workspaceRuntimeCopies)
	started := time.Now()
	identity, err := runWorkspaceRuntimeExport(ctx, command, platform, metadata)
	if b.ManagedBuilder && binding == nil {
		slog.InfoContext(ctx, "Managed BuildKit runtime probe result", "event", "buildkit_runtime_probe",
			"solve_and_export_ms", time.Since(started).Milliseconds(), "confirmed", err == nil)
	}
	if err == nil && managedID != "" {
		if _, current, checkErr := b.currentManagedBuilder(ctx); checkErr != nil || current.ID != managedID {
			return "", errors.New("managed BuildKit changed during runtime measurement")
		}
	}
	return identity, err
}

func removeWorkspaceRuntimeAlias(ctx context.Context, docker, alias string) error {
	output, err := runOwnedCommand(ctx, exec.Command(docker, "image", "rm", "--no-prune", alias))
	if err == nil || strings.Contains(strings.ToLower(string(output)), "no such image") {
		return nil
	}
	return &ClassifiedError{Class: FailureInfrastructure, Code: workspaceRuntimeAliasCleanupFailed, Stage: "runtime_identity", Message: "The workspace runtime probe alias could not be removed", Err: err}
}

func runWorkspaceRuntimeExport(ctx context.Context, command *exec.Cmd, platform string, metadata workspaceBaseInputs) (string, error) {
	reader, writer := io.Pipe()
	stderr := &commandOutput{}
	done := make(chan error, 1)
	go func() {
		done <- runOwnedCommandStreams(ctx, command, writer, stderr)
		_ = writer.Close()
	}()
	identity, parseErr := hashWorkspaceRuntimeTar(reader, platform, metadata)
	_ = reader.CloseWithError(parseErr)
	if err := <-done; err != nil {
		if errors.Is(parseErr, errWorkspaceRuntimeUnmeasurable) || parseErr != nil && errors.Is(err, parseErr) {
			return "", parseErr
		}
		return "", fmt.Errorf("export frozen workspace runtime: %w: %s", err, boundedCommandOutput(stderr.Bytes()))
	}
	return identity, parseErr
}

type workspaceRuntimeTarEntry struct {
	digest [sha256.Size]byte
	link   string // A hard link's archive-relative target.
}

func hashWorkspaceRuntimeTar(stream io.Reader, platform string, metadata workspaceBaseInputs) (string, error) {
	limited := &io.LimitedReader{R: stream, N: workspaceRuntimeTarLimit + 1}
	reader := tar.NewReader(limited)
	entries := make(map[string]workspaceRuntimeTarEntry)
	seen := make(map[string]byte)
	var size int64
	for {
		left := limited.N
		header, err := reader.Next()
		if limited.N == 0 {
			return "", fmt.Errorf("%w: tar exceeds probe size limit", errWorkspaceRuntimeUnmeasurable)
		}
		if errors.Is(err, io.EOF) {
			// archive/tar also accepts EOF without an end marker. Require the
			// complete exporter footer after the previous entry's padding.
			if left-limited.N != (512-size%512)%512+1024 {
				return "", errors.New("incomplete workspace runtime tar footer")
			}
			break
		}
		if err != nil {
			return "", fmt.Errorf("read workspace runtime tar: %w", err)
		}
		if len(seen) == workspaceRuntimeEntryLimit || header.Size >= limited.N {
			return "", fmt.Errorf("%w: tar exceeds probe limits", errWorkspaceRuntimeUnmeasurable)
		}
		size = header.Size
		name, err := workspaceRuntimeTarPath(header.Name)
		if err != nil {
			return "", err
		}
		if _, exists := seen[name]; exists {
			return "", fmt.Errorf("duplicate workspace runtime tar path %q", name)
		}
		seen[name] = header.Typeflag
		switch name {
		case ".", "opt", "opt/pandbox", "etc", "etc/profile.d":
			if header.Typeflag != tar.TypeDir {
				return "", fmt.Errorf("workspace runtime tar parent %q is not a directory", name)
			}
			continue
		}
		if name != "opt/pandbox/runtime" && !strings.HasPrefix(name, "opt/pandbox/runtime/") &&
			name != "etc/profile.d/pandbox-tools.sh" && name != "etc/claude-code" && !strings.HasPrefix(name, "etc/claude-code/") {
			return "", fmt.Errorf("unexpected path in workspace runtime tar: %q", name)
		}
		entry, err := hashWorkspaceRuntimeEntry(reader, header)
		if err != nil {
			return "", fmt.Errorf("read workspace runtime path %q: %w", name, err)
		}
		entries[name] = entry
	}
	script := seen["etc/profile.d/pandbox-tools.sh"]
	if seen["opt/pandbox/runtime"] != tar.TypeDir || seen["etc/claude-code"] != tar.TypeDir ||
		(script != tar.TypeReg && script != tar.TypeSymlink && script != tar.TypeLink) {
		return "", errors.New("workspace runtime tar is missing a copied path")
	}
	if err := finishWorkspaceRuntimeTar(limited); err != nil {
		return "", err
	}

	names := slices.Sorted(maps.Keys(entries))
	// Every member of an inode group hashes the same metadata and names its
	// smallest path, independent of which member carried the data in the tar.
	roots, representatives := make(map[string]string), make(map[string]string)
	var rootOf func(string) (string, error)
	rootOf = func(name string) (string, error) {
		if root, found := roots[name]; found && root != "" {
			return root, nil
		} else if found || seen[name] == 0 || seen[name] == tar.TypeDir {
			return "", fmt.Errorf("invalid hard link target %q in workspace runtime tar", name)
		}
		entry := entries[name]
		if entry.link == "" {
			roots[name] = name
			return name, nil
		}
		roots[name] = ""
		root, err := rootOf(entry.link)
		if err != nil {
			return "", err
		}
		roots[name] = root
		return root, nil
	}
	h := sha256.New()
	for _, field := range []string{"pandbox-workspace-runtime-v1", platform, metadata.Prerequisite, metadata.Protocol, metadata.Contract} {
		writeWorkspaceRuntimeField(h, field)
	}
	for _, name := range names {
		root := name
		if seen[name] != tar.TypeDir {
			var err error
			root, err = rootOf(name)
			if err != nil {
				return "", err
			}
		}
		if representatives[root] == "" {
			representatives[root] = name
		}
		writeWorkspaceRuntimeField(h, name)
		writeWorkspaceRuntimeField(h, representatives[root])
		entry := entries[root]
		h.Write(entry.digest[:])
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func workspaceRuntimeTarPath(name string) (string, error) {
	if name == "" || path.IsAbs(name) || strings.ContainsRune(name, 0) || slices.Contains(strings.Split(name, "/"), "..") {
		return "", fmt.Errorf("invalid path in workspace runtime tar: %q", name)
	}
	return path.Clean(name), nil
}

func hashWorkspaceRuntimeEntry(reader io.Reader, header *tar.Header) (workspaceRuntimeTarEntry, error) {
	var entry workspaceRuntimeTarEntry
	h := sha256.New()
	if header.Typeflag == tar.TypeLink {
		var err error
		entry.link, err = workspaceRuntimeTarPath(header.Linkname)
		return entry, err
	}
	switch header.Typeflag {
	case tar.TypeReg, tar.TypeDir, tar.TypeSymlink, tar.TypeChar, tar.TypeBlock, tar.TypeFifo:
	default:
		return entry, fmt.Errorf("%w: unsupported tar entry type %d", errWorkspaceRuntimeUnmeasurable, header.Typeflag)
	}
	for _, name := range slices.Sorted(maps.Keys(header.PAXRecords)) {
		if strings.HasPrefix(name, "GNU.sparse.") {
			return entry, fmt.Errorf("%w: sparse tar entry", errWorkspaceRuntimeUnmeasurable)
		}
		if strings.HasPrefix(name, "SCHILY.xattr.") {
			writeWorkspaceRuntimeField(h, name)
			writeWorkspaceRuntimeField(h, header.PAXRecords[name])
		}
	}
	// A zero-length attribute name terminates the sequence. All fields retain
	// their original bytes, including binary PAX values and symlink targets.
	writeWorkspaceRuntimeField(h, "")
	for _, value := range []int64{int64(header.Typeflag), header.Mode, int64(header.Uid), int64(header.Gid), header.Devmajor, header.Devminor} {
		h.Write(binary.AppendVarint(nil, value))
	}
	writeWorkspaceRuntimeField(h, header.Linkname)
	if header.Typeflag == tar.TypeReg {
		content := sha256.New()
		if _, err := io.Copy(content, reader); err != nil {
			return entry, err
		}
		h.Write(content.Sum(nil))
	}
	h.Sum(entry.digest[:0])
	return entry, nil
}

func finishWorkspaceRuntimeTar(reader *io.LimitedReader) error {
	var block [512]byte
	for reader.N > 0 {
		_, err := io.ReadFull(reader, block[:])
		if reader.N == 0 {
			break
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil || block != [512]byte{} {
			return errors.New("invalid trailing data in workspace runtime tar")
		}
	}
	return fmt.Errorf("%w: tar exceeds probe size limit", errWorkspaceRuntimeUnmeasurable)
}

func writeWorkspaceRuntimeField(h hash.Hash, value string) {
	h.Write(binary.AppendUvarint(nil, uint64(len(value))))
	h.Write([]byte(value))
}
