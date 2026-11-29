//go:build toolintegration

package tools

import (
	"context"
	"os"
	"os/exec"
	"sort"
	"strings"
	"testing"
)

const sourceInstallerParentGraph = `source "$1"
SOURCE_TEMP=$2 SOURCE_BUILDER=$3 PINNED_DOCKER_CONTEXT=$4
platform=$5 parent=$6 child=$7
shift 7
root=$SOURCE_TEMP
for item in parent child; do
 tag=$parent; [[ "$item" != child ]] || tag=$child
 pandbox_source_build_command docker build --provenance=false --platform "$platform" "$@" -t "$tag" "$root/$item"
 "${PANDBOX_SOURCE_COMMAND[@]}"
 pandbox_source_build_record
done
layers=$(docker --context "$PINNED_DOCKER_CONTEXT" image inspect --format '{{len .RootFS.Layers}}' "$child")
[[ "$layers" == 2 ]]
echo PANDBOX_SOURCE_INSTALL_INPUTS_PASS
`

type sourceInstallerTarget struct {
	builder, platform string
	labels            map[string]string
}

func requireSourceInstallerTarget(t *testing.T, ctx context.Context, builder BuildxBuilder) sourceInstallerTarget {
	t.Helper()
	name, binding, err := builder.selectedLocalBuilder(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if binding == nil {
		if os.Getenv("CI_JOB_ID") != "" {
			t.Fatal("required CI source builder binding missing")
		}
		t.Skip("explicit container builder integration required")
	}
	return sourceInstallerTarget{builder: name, platform: binding.Platform, labels: builder.ImageLabels}
}

func (target sourceInstallerTarget) labelArguments() []string {
	keys := make([]string, 0, len(target.labels))
	for key := range target.labels {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var arguments []string
	for _, key := range keys {
		arguments = append(arguments, "--label", key+"="+target.labels[key])
	}
	return arguments
}

func (f sourceInstallerFixture) command(t *testing.T, ctx context.Context, target sourceInstallerTarget) *exec.Cmd {
	t.Helper()
	contextName, err := runOwnedCommand(ctx, exec.Command("docker", "context", "show"))
	if err != nil {
		t.Fatal(err)
	}
	arguments := []string{"-ceu", sourceInstallerParentGraph, "source-installer", "/opt/pandbox/installer-source/source-build.sh", f.root, target.builder, strings.TrimSpace(string(contextName)), target.platform, f.parent, f.child}
	return exec.Command("bash", append(arguments, target.labelArguments()...)...)
}

func testSourceInstallerParentTransport(t *testing.T, ctx context.Context, builder BuildxBuilder) {
	target := requireSourceInstallerTarget(t, ctx, builder)
	fixture := newSourceInstallerFixture(t)
	output, err := runOwnedCommand(ctx, fixture.command(t, ctx, target))
	if err != nil || !strings.Contains(string(output), "PANDBOX_SOURCE_INSTALL_INPUTS_PASS") {
		t.Fatalf("native source installer transport: %v %s", err, output)
	}
	t.Log("PANDBOX_SOURCE_INSTALL_INPUTS_PASS local_parent=verified registry_parent=absent child_layers=2")
}
