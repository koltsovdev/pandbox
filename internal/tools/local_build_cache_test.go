package tools

import (
	"bytes"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLocalBuildArgumentsWorkspaceProvenance(t *testing.T) {
	key := strings.Repeat("a", 64)
	for _, tc := range []struct {
		name, key, wantCache     string
		ownedBuilder, containerd bool
		wantErr                  bool
	}{
		{name: "Docker local cache", key: key, wantCache: "local"},
		{name: "owned builder local cache", ownedBuilder: true, key: key, wantCache: "local"},
		{name: "Docker no workspace key"},
		{name: "owned builder no workspace key", ownedBuilder: true},
		{name: "Docker invalid key", key: "invalid", wantErr: true},
		{name: "owned builder invalid key", ownedBuilder: true, key: "invalid", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b BuildxBuilder
			if tc.ownedBuilder {
				b, _, _ = inputTransportFixture(t)
			} else {
				docker := filepath.Join(t.TempDir(), "docker")
				if err := os.WriteFile(docker, []byte("#!/bin/sh\nprintf 'Driver: docker\\n'\n"), 0700); err != nil {
					t.Fatal(err)
				}
				b.DockerBinary = docker
			}
			b.workspaceCacheKey = tc.key
			var recorded bytes.Buffer
			previous := log.Writer()
			log.SetOutput(&recorded)
			t.Cleanup(func() { log.SetOutput(previous) })
			args, _, err := b.localBuildArguments(t.Context(), localEngineDetails{Containerd: tc.containerd})
			if (err != nil) != tc.wantErr {
				t.Fatalf("args=%v err=%v", args, err)
			}
			if tc.wantCache == "" {
				if strings.Contains(recorded.String(), "workspace build dependency_key=") {
					t.Fatalf("reported dependency provenance without a valid workspace key: %s", &recorded)
				}
				return
			}
			want := "workspace build dependency_key=" + key + " cache=" + tc.wantCache
			if strings.Count(recorded.String(), want) != 1 {
				t.Fatalf("want one %q, got %q", want, recorded.String())
			}
			joined := strings.Join(args, " ")
			if strings.Contains(joined, "--cache-to") || strings.Contains(joined, "--cache-from") {
				t.Fatalf("cache provenance disagrees with build arguments: %s; args=%v", &recorded, args)
			}
		})
	}
}

func TestLocalBuildArgumentsInspectCapabilities(t *testing.T) {
	for _, tc := range []struct {
		name, driver        string
		containerd, wantErr bool
		exporter            string
	}{
		{name: "classic Docker", driver: "docker", exporter: "docker"},
		{name: "containerd Docker", driver: "docker", containerd: true, exporter: "image"},
		{name: "container builder named default", driver: "docker-container", containerd: true, wantErr: true},
		{name: "missing driver", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			docker := filepath.Join(dir, "docker")
			if err := os.WriteFile(docker, []byte("#!/bin/sh\nprintf 'Driver: "+tc.driver+"\\n'\n"), 0700); err != nil {
				t.Fatal(err)
			}
			b := BuildxBuilder{DockerBinary: docker, Builder: "arbitrary-name", workspaceCacheKey: strings.Repeat("a", 64)}
			args, exporter, err := b.localBuildArguments(t.Context(), localEngineDetails{Containerd: tc.containerd})
			if (err != nil) != tc.wantErr {
				t.Fatalf("args=%v exporter=%s err=%v", args, exporter, err)
			}
			if tc.wantErr {
				return
			}
			if exporter != tc.exporter {
				t.Fatalf("exporter=%s", exporter)
			}
		})
	}
}

func TestLocalEngineImageStoreObservation(t *testing.T) {
	for _, tc := range []struct {
		name, status string
		want         bool
	}{
		{"classic", `[["Backing Filesystem","extfs"]]`, false},
		{"containerd", `[["driver-type","io.containerd.snapshotter.v1"]]`, true},
		{"unknown", `null`, false},
		{"unrelated", `[["arbitrary","io.containerd.snapshotter.v1"]]`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			docker := filepath.Join(dir, "docker")
			body := `{"ID":"engine","OSType":"linux","Architecture":"aarch64","DriverStatus":` + tc.status + `}`
			if err := os.WriteFile(docker, []byte("#!/bin/sh\nprintf '%s\\n' '"+body+"'\n"), 0700); err != nil {
				t.Fatal(err)
			}
			info, err := (BuildxBuilder{DockerBinary: docker, EngineID: "engine"}).inspectLocalEngine(t.Context())
			if err != nil || info.Containerd != tc.want || info.Platform != "linux/arm64" {
				t.Fatalf("%+v %v", info, err)
			}
			if _, err := (BuildxBuilder{DockerBinary: docker, EngineID: "other"}).inspectLocalEngine(t.Context()); err == nil {
				t.Fatal("Engine change accepted")
			}
		})
	}
}
