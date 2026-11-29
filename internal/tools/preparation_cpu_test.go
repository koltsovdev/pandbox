package tools

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/koltsovdev/pandbox/internal/preparationlimits"
	"github.com/moby/moby/client"
)

func TestBuilderCPUSampleRequiresCompleteCounters(t *testing.T) {
	const cpu = `"cpu_usage":{"total_usage":50001},"throttling_data":{"periods":0,"throttled_periods":0,"throttled_time":0}`
	id := strings.Repeat("a", 64)
	for _, tc := range []struct {
		name, counters string
		stall, valid   bool
	}{
		{name: "complete", counters: cpu, valid: true},
		{name: "missing", counters: `"cpu_usage":{"total_usage":50001}`},
		{name: "unavailable", stall: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.URL.Path == "/_ping":
					w.Header().Set("API-Version", "1.55")
				case strings.HasSuffix(r.URL.Path, "/containers/"+id+"/stats"):
					if r.URL.Query().Get("stream") != "false" || r.URL.Query().Get("one-shot") != "true" {
						t.Error("stats was not a one-shot sample")
					}
					if tc.stall {
						<-r.Context().Done()
						return
					}
					fmt.Fprintf(w, `{"id":%q,"read":"2026-11-27T23:50:01Z","cpu_stats":{%s}}`, id, tc.counters)
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			cli, err := client.New(client.WithHost(server.URL))
			if err != nil {
				t.Fatal(err)
			}
			defer cli.Close()
			ctx, cancel := context.WithTimeout(t.Context(), preparationCPUDeadline)
			defer cancel()
			got := sampleBuilderCPU(ctx, cli, id)
			if tc.valid != !got.at.IsZero() || (tc.valid && got.counters != (preparationlimits.CPUCounters{Usage: 50001})) {
				t.Fatalf("unexpected CPU sample: %+v", got)
			}
		})
	}
}

func TestBuilderCPUMarksDoNotWaitOnStatsOrTreatCachedProgressAsLive(t *testing.T) {
	target := &managedBuilderContainer{endpoint: "unix:///fixture/docker.sock"}
	target.State.StartedAt = "fixture"
	marks := &builderCPUMarks{ctx: t.Context(), target: target}
	marks.busy.Store(true)
	now := time.Now()
	export := buildxStatus{ID: "export", Name: "exporting to docker", Started: &now, Completed: &now}
	marks.observe(export)
	if marks.exportStarted {
		t.Fatal("completed-only progress started an export window")
	}
	acquire := buildxStatus{ID: "mise", Name: "[dependencies 1/1] RUN mise --no-hooks install --locked", Started: &now, Cached: true}
	marks.observe(acquire)
	acquire.Cached = false
	marks.observe(acquire)
	export.Completed = nil
	marks.observe(export)
	marks.observe(buildxStatus{ID: "other", Completed: &now})
	if marks.acquisitionID != acquire.ID || marks.samples[cpuAcquire].Load() != nil || marks.acquisitionFinished || !marks.exportStarted || marks.samples[cpuExport].Load() != nil {
		t.Fatal("busy sampler queued an additional read or matched unrelated acquisition completion")
	}
	marks.observe(buildxStatus{ID: "mise", Completed: &now})
	if !marks.acquisitionFinished || marks.samples[cpuAcquired].Load() != nil {
		t.Fatal("matching completion should close the window without blocking on the previous sample")
	}
}

func TestManagedPublicationDoesNotWaitForCPUStats(t *testing.T) {
	for _, afterSolve := range []bool{false, true} {
		t.Run(map[bool]string{false: "before_solve", true: "after_solve"}[afterSolve], func(t *testing.T) {
			b, root, image := managedPublicationFixture(t)
			socket := filepath.Join(root, "s")
			listener, err := net.Listen("unix", socket)
			if err != nil {
				t.Fatal(err)
			}
			endpoint := "unix://" + socket
			t.Setenv("DOCKER_HOST", endpoint)
			setFixtureBuilderStart(t, root)
			path := filepath.Join(root, "definition")
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte(strings.Replace(string(data), "unix:///var/run/docker.sock", endpoint, 1)), 0600); err != nil {
				t.Fatal(err)
			}
			proof := filepath.Join(root, "proof")
			script, err := os.ReadFile(b.DockerBinary)
			if err != nil {
				t.Fatal(err)
			}
			script = []byte(strings.Replace(string(script), "root=${0%/*}", `root=${0%/*}
if [ "$1 $2" = 'container inspect' ] && [ -f "$root/local-image-fixture.json" ]; then
  printf reached > "$root/proof"
fi`, 1))
			if err := os.WriteFile(b.DockerBinary, script, 0700); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			var requests atomic.Int32
			var dispatched atomic.Bool
			ready, stalled := make(chan struct{}), make(chan struct{})
			server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/_ping":
					w.Header().Set("API-Version", "1.55")
				case strings.HasSuffix(r.URL.Path, "/containers/"+currentManagedID+"/stats"):
					if afterSolve && requests.Add(1) == 1 {
						fmt.Fprint(w, `{"read":"2026-11-27T23:50:01Z","cpu_stats":{"cpu_usage":{"total_usage":1},"throttling_data":{"periods":0,"throttled_periods":0,"throttled_time":0}}}`)
						close(ready)
						return
					}
					close(stalled)
					// Limit the delay before the next required boundary. Once
					// it is reached, ordinary fixture I/O gets the outer budget.
					budget := time.AfterFunc(240*time.Millisecond, func() {
						if afterSolve {
							if _, err := os.Stat(proof); err != nil {
								cancel()
							}
						} else if !dispatched.Load() {
							cancel()
						}
					})
					defer budget.Stop()
					<-r.Context().Done()
				case strings.HasSuffix(r.URL.Path, "/containers/"+currentManagedID+"/json"):
					fmt.Fprintf(w, `{"Id":%q,"State":{"Running":true,"StartedAt":"2026-11-27T23:50:00Z"}}`, currentManagedID)
				default:
					t.Errorf("unexpected request: %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			})}
			go server.Serve(listener)
			defer server.Close()

			ctx = context.WithValue(ctx, progressContextKey{}, buildProgressSink(func(stage string) error {
				if stage == "building" {
					if afterSolve {
						select {
						case <-ready:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					dispatched.Store(true)
				}
				return nil
			}))
			a := Artifact{BuildKey: strings.Repeat("a", 64), BuildInputDigest: strings.Repeat("b", 64),
				Platform: "linux/amd64", Generation: 1, Claimant: b.OwnerScope}
			local, err := b.materializeLocal(ctx, LocalMaterializationRecipe{Artifact: a, Directory: root})
			if err != nil || local.ImageID != image || ctx.Err() != nil {
				t.Fatalf("stats stalled the managed publication: %+v, %v", local, err)
			}
			got, err := os.ReadFile(filepath.Join(root, "publications"))
			if err != nil || strings.TrimSpace(string(got)) != "pandbox-artifact:"+buildAttemptIdentity(a) {
				t.Fatalf("exact locator was not published: %v", err)
			}
			select {
			case <-stalled:
			case <-time.After(time.Second):
				t.Fatal("optional sampler never reached the stalled read")
			}
		})
	}
}
