package tools

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestBuilderBindingAndRecords reads the bound builder's binding and asks it
// for BuildKit's totals by name; no command creates, selects, bootstraps or
// starts a builder. Without a binding V1 builds with the Engine's builder.
func TestBuilderBindingAndRecords(t *testing.T) {
	b, root, binding := inputTransportFixture(t)
	script := `#!/bin/sh
printf '%s\n' "$*" >> "$INPUT_FIXTURE/storage-commands"
case "$1 $2" in
 'buildx du') printf 'ID\tRECLAIMABLE\tSIZE\tLAST ACCESSED\nabc\ttrue\t1.5GB\t2 days ago\nReclaimable:\t1.2GB\nTotal:\t\t1.5GB\n';;
 *) echo unsupported >&2; exit 1;;
esac
`
	b.DockerBinary = filepath.Join(root, "docker-storage")
	if err := os.WriteFile(b.DockerBinary, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	bound, err := b.BuilderBinding(t.Context())
	if err != nil || !bound.Bound || bound.EngineID != binding.EngineID || bound.ContainerID != binding.BuilderContainerID || bound.Name != binding.Builder {
		t.Fatalf("binding %+v %v", bound, err)
	}
	total, reclaimable, err := b.BuilderRecords(t.Context(), bound.Name)
	if err != nil || total == nil || *total != 1_500_000_000 || *reclaimable != 1_200_000_000 {
		t.Fatalf("records %v %v %v", total, reclaimable, err)
	}
	commands, _ := os.ReadFile(filepath.Join(root, "storage-commands"))
	if strings.TrimSpace(string(commands)) != "buildx du --builder "+binding.Builder {
		t.Fatalf("commands %s", commands)
	}

	t.Setenv("DOCKER_CONFIG", t.TempDir())
	if unbound, err := (BuildxBuilder{DockerBinary: "/nonexistent/docker"}).BuilderBinding(t.Context()); err != nil || unbound.Bound {
		t.Fatalf("%+v %v", unbound, err)
	}
}

func TestBuildxTotalsReadsOnlyTheSummary(t *testing.T) {
	total, reclaimable := buildxTotals([]byte("ID\tRECLAIMABLE\tSIZE\nxyz\ttrue\t9GB\nShared:\t0B\nPrivate:\t863.9MB\nReclaimable:\t863.9MB\nTotal:\t\t863.9MB\n"))
	if total == nil || *total != 863_900_000 || reclaimable == nil || *reclaimable != 863_900_000 {
		t.Fatalf("%v %v", total, reclaimable)
	}
	if total, _ := buildxTotals([]byte("error: no builder\n")); total != nil {
		t.Fatal("totals from an error")
	}
}
