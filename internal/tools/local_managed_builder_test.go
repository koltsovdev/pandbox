package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/distribution/reference"

	"golang.org/x/sys/unix"
)

func TestManagedBuilderLocksDrainAndFencesOtherEngines(t *testing.T) {
	t.Setenv("BUILDX_CONFIG", t.TempDir())
	t.Setenv("DOCKER_CONFIG", t.TempDir())
	docker := filepath.Join(t.TempDir(), "docker")
	log := filepath.Join(t.TempDir(), "commands")
	t.Setenv("TEST_DOCKER_COMMANDS", log)
	if err := os.WriteFile(docker, []byte(`#!/bin/sh
printf '%s\n' "$*" >>"$TEST_DOCKER_COMMANDS"
case "$1" in
  info) echo '{"ID":"other-engine","OSType":"linux","Architecture":"amd64","CgroupVersion":"2"}';;
  *) exit 97;;
esac
`), 0700); err != nil {
		t.Fatal(err)
	}
	b := BuildxBuilder{DockerBinary: docker, ManagedBuilder: true, BuilderOwner: "some-installation", EngineID: "wanted-engine"}
	m, err := b.managedBuilder()
	if err != nil {
		t.Fatal(err)
	}
	shared, err := m.acquire(t.Context(), unix.LOCK_SH)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 70*time.Millisecond)
	defer cancel()
	if err := b.InitializeManagedBuilder(ctx); !errors.Is(err, context.DeadlineExceeded) {
		shared()
		t.Fatalf("policy initialization crossed a running Solve: %v", err)
	}
	shared()
	if _, err := os.Stat(log); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("policy change accessed the Engine before drain: %v", err)
	}
	if err := b.InitializeManagedBuilder(t.Context()); err == nil {
		t.Fatal("builder appeared on an unexpected Engine")
	}
	if name, _, err := b.selectedLocalBuilder(t.Context()); err == nil || name == "default" {
		t.Fatalf("unconfirmed Engine selected builder %q: %v", name, err)
	}
	if got, err := os.ReadFile(log); err != nil || strings.Count(string(got), "info --format") != 2 || strings.Count(string(got), "\n") != 2 {
		t.Fatalf("unexpected Engine operations: %q, %v", got, err)
	}
}

func TestManagedBuildxCannotBootstrapOnNameLoss(t *testing.T) {
	if _, err := reference.ParseNormalizedNamed(managedBootstrapImage); err == nil {
		t.Fatal("the Docker container driver can resolve its fallback image")
	}
}

func TestManagedBuildKitConfigMatchesOnlyReleasePolicy(t *testing.T) {
	buildxFormat := "\n[worker]\n\n  [worker.oci]\n    enabled = true\n    gc = true\n    max-parallelism = 1\n    maxUsedSpace = \"8GB\"\n    minFreeSpace = \"4GB\"\n    reservedSpace = \"1GB\"\n\n  [worker.containerd]\n    enabled = false\n"
	if !managedBuildkitConfigMatches(buildxFormat) {
		t.Fatal("Buildx TOML formatting did not match the release policy")
	}
	for _, changed := range []string{
		strings.Replace(buildxFormat, "max-parallelism = 1", "max-parallelism = 2", 1),
		strings.Replace(buildxFormat, "8GB", "80GB", 1),
		strings.Replace(buildxFormat, "enabled = false", "enabled = true", 1),
	} {
		if managedBuildkitConfigMatches(changed) {
			t.Fatalf("changed worker policy passed: %s", changed)
		}
	}
}

func TestManagedPostSolveRefusalCannotPublishAfterTakeover(t *testing.T) {
	for _, loseRefusalWrite := range []bool{false, true} {
		t.Run(fmt.Sprint("lost_refusal_write=", loseRefusalWrite), func(t *testing.T) {
			root := t.TempDir()
			t.Setenv("DOCKER_HOST", "unix:///var/run/docker.sock")
			t.Setenv("DOCKER_CONTEXT", "")
			t.Setenv("BUILDX_CONFIG", root)
			t.Setenv("DOCKER_CONFIG", root)
			b := BuildxBuilder{DockerBinary: filepath.Join(root, "docker"), ManagedBuilder: true, BuilderOwner: "installation", OwnerScope: "installation", EngineID: "test-engine"}
			m, err := b.managedBuilder()
			if err != nil {
				t.Fatal(err)
			}
			definition := map[string]any{"Name": m.name, "Driver": "docker-container", "Nodes": []any{map[string]any{
				"Name": m.node, "Endpoint": "unix:///var/run/docker.sock", "DriverOpts": m.driverOptions(),
			}}}
			write := func(name string, value any) {
				t.Helper()
				raw, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(root, name), raw, 0600); err != nil {
					t.Fatal(err)
				}
			}
			write("definition", definition)
			for _, id := range []string{strings.Repeat("a", 64), strings.Repeat("b", 64)} {
				write(id[:1], map[string]any{"Id": id, "Name": "/" + m.container,
					"Config": map[string]any{"Image": managedBuildkitImage, "Env": []string{managedBuilderOwnerEnv + "=" + m.owner, managedBuilderPolicyEnv + "=" + m.policy}, "Labels": map[string]string{managedBuilderOwnerLabel: m.owner}},
					"State":  map[string]bool{"Running": true}, "Mounts": []any{map[string]any{"Type": "volume", "Name": m.volume, "Destination": "/var/lib/buildkit", "RW": true}},
					"HostConfig": map[string]any{"NetworkMode": "bridge", "CgroupnsMode": "private", "Memory": managedBuildkitMemory, "CpuPeriod": managedBuildkitPeriod, "CpuQuota": managedBuildkitQuota}})
			}
			write("volume", map[string]any{"Name": m.volume, "Driver": "local", "Labels": map[string]string{managedBuilderOwnerLabel: m.owner}})
			if err := os.WriteFile(filepath.Join(root, "config"), []byte(managedBuildkitConfig), 0600); err != nil {
				t.Fatal(err)
			}
			const fixture = `#!/bin/sh
root=$(dirname "$0")
case "$1 $2" in
  'buildx ls') cat "$root/definition"; exit 0;;
  'container inspect')
    if [ -f "$root/replaced" ]; then cat "$root/b"; else cat "$root/a"; fi
    exit 0;;
  'volume inspect') cat "$root/volume"; exit 0;;
  'image inspect')
    for arg in "$@"; do ref="$arg"; done
    case "$ref" in
      pandbox-artifact:*|pandbox-unverified-artifact:*)
        if [ "$ref" != "$(cat "$root/loaded" 2>/dev/null)" ]; then echo 'No such image' >&2; exit 1; fi
        if [ "$4" = '{{.Id}}' ]; then
          echo 'sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd'
          exit 0
        fi;;
    esac;;
  'image rm')
    if [ "$3" = "$(cat "$root/loaded")" ]; then rm "$root/loaded"; fi
    exit 0;;
esac
if [ "$1" = exec ]; then cat "$root/config"; exit 0; fi
`
			const solve = `
if [ "$1 $2" = 'buildx build' ]; then
  while [ "$#" -gt 1 ]; do
    if [ "$1" = -t ]; then printf '%s\n' "$2" > "$(dirname "$0")/loaded"; break; fi
    shift
  done
  touch "$(dirname "$0")/replaced"
fi
exit 0
`
			script := fixture + strings.TrimPrefix(localDockerFixtureScript(solve), "#!/bin/sh\n")
			if err := os.WriteFile(b.DockerBinary, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			a := Artifact{BuildKey: strings.Repeat("a", 64), BuildInputDigest: strings.Repeat("b", 64), Platform: "linux/amd64", Claimant: "initial", Generation: 1}
			var saved *MaterializationAttempt
			ctx := context.WithValue(t.Context(), materializationSinkKey{}, materializationSink(func(attempt *MaterializationAttempt) error {
				if attempt.Finished && loseRefusalWrite {
					return errors.New("worker died before recording the refusal")
				}
				copy := *attempt
				saved = &copy
				return nil
			}))
			recipe := LocalMaterializationRecipe{Artifact: a, Directory: t.TempDir()}
			if _, err := b.materializeLocal(ctx, recipe); err == nil || saved == nil || !saved.Dispatched || saved.Candidate != nil {
				t.Fatalf("post-Solve refusal was not preserved: %+v, %v", saved, err)
			}
			if _, err := os.Stat(filepath.Join(root, "loaded")); err != nil {
				t.Fatalf("fixture must have loaded an output: %v", err)
			}
			recipe.Artifact.Attempt = saved
			recipe.Artifact.Claimant, recipe.Artifact.Generation = "replacement", 2
			legacy := b
			legacy.ManagedBuilder = false
			for _, worker := range []BuildxBuilder{b, legacy} {
				if local, err := worker.materializeLocal(ctx, recipe); err == nil || local.ImageID != "" || saved.Candidate != nil {
					t.Fatalf("worker recovered an image that crossed the builder fence: %+v, %v", local, err)
				}
			}
			next, err := prepareMaterializationAttempt(ctx, b, recipe.Artifact)
			if err != nil || next == nil {
				t.Fatalf("takeover could not reconcile the existing intent: %v", err)
			}
			_, staged := os.Stat(filepath.Join(root, "loaded"))
			if loseRefusalWrite {
				if next.ID != saved.ID || staged != nil {
					t.Fatalf("unconfirmed completion lost its attempt and cleanup fence: %+v, %v", next, staged)
				}
			} else if next.ID == saved.ID || !errors.Is(staged, os.ErrNotExist) {
				t.Fatalf("completed refusal retained its staged export or reused its attempt: %+v, %v", next, staged)
			}
		})
	}
}
