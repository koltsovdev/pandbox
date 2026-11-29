package tools

import (
	"context"
	"testing"
)

func TestBuildxCacheMeasurementsComeFromCompletedVertices(t *testing.T) {
	var observed []buildxStatus
	parser := &buildxProgressParser{ctx: context.Background(), observe: func(vertex buildxStatus) {
		observed = append(observed, vertex)
	}}
	for _, line := range []string{
		`{"id":"warm","name":"[dependencies 9/9] RUN /usr/local/bin/mise --no-hooks install --locked","cached":true,"started":"2026-01-01T00:00:00Z","completed":"2026-01-01T00:00:01Z"}`,
		`{"vertexes":[{"digest":"cold","name":"[dependencies 9/9] RUN /usr/local/bin/mise --no-hooks install --locked","cached":false,"started":"2026-01-01T00:00:00Z","completed":"2026-01-01T00:00:02Z"}]}`,
		`{"id":"unfinished","name":"[dependencies 9/9] RUN mise --no-hooks install --locked","started":"2026-01-01T00:00:00Z"}`,
		`{"id":"npm","name":"[dependencies 4/4] RUN npm ci --omit=dev --ignore-scripts=false","cached":true,"started":"2026-01-01T00:00:00Z","completed":"2026-01-01T00:00:01Z"}`,
		`{"id":"probe","name":"[stage-1 4/4] RUN run_probe managed_exec --file /bundle/result.json","started":"2026-01-01T00:00:00Z","completed":"2026-01-01T00:00:04Z"}`,
		`{"id":"transfer","name":"exporting to image","started":"2026-01-01T00:00:00Z","completed":"2026-01-01T00:00:03Z"}`,
	} {
		if _, err := parser.Write([]byte(line + "\n")); err != nil {
			t.Fatal(err)
		}
	}
	if len(parser.measurements) != 5 || parser.measurements["npm"].Kind != "acquisition" || !parser.measurements["npm"].Cached || parser.measurements["probe"].Kind != "capability_verification" || parser.measurements["probe"].Seconds != 4 || !parser.measurements["warm"].Cached || parser.measurements["cold"].Cached || parser.measurements["cold"].Seconds != 2 || parser.measurements["transfer"].Kind != "export" {
		t.Fatalf("invalid actual phase observations: %+v", parser.measurements)
	}
	if len(observed) != 6 || observed[1].ID != "cold" || observed[2].ID != "unfinished" || observed[2].Started == nil || observed[2].Completed != nil {
		t.Fatalf("observer missed the named build progress: %+v", observed)
	}
}
