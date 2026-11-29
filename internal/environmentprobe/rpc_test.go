package environmentprobe

import (
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/koltsovdev/pandbox/internal/session"
)

func TestClosingSupersededListenerLeavesCurrentManagerSocket(t *testing.T) {
	directory, err := os.MkdirTemp("", "pdp-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(directory) })
	socket := filepath.Join(directory, "probe.sock")
	fixture, request := probeFixture(t)
	manager := &Manager{Scope: session.EnvironmentProbeScope{InstallationID: "test", Generation: 2},
		Store: fixture, Sessions: fixture, Runtime: fakeAgent{fixture}, Logger: slog.Default()}
	closeFirst, err := Listen(t.Context(), socket, manager, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer closeFirst()
	closeSecond, err := Listen(t.Context(), socket, manager, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer closeSecond()
	closeFirst()
	result, err := Client(socket)(t.Context(), request)
	if err != nil || !result.Published {
		t.Fatalf("the current Manager became unreachable: %+v %v", result, err)
	}
}

func TestConfirmationRPCOnlyRetriesAnUndispatchedCall(t *testing.T) {
	directory, err := os.MkdirTemp("", "pdp-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(directory) })
	socket := filepath.Join(directory, "probe.sock")
	call := Client(socket)
	_, request := probeFixture(t)
	result, err := call(t.Context(), request)
	if err != nil || !result.Retryable {
		t.Fatalf("a missing socket should be retryable before dispatch: %+v %v", result, err)
	}

	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	})}
	defer server.Close()
	go func() { _ = server.Serve(listener) }()

	result, err = call(t.Context(), request)
	if err == nil || result.Retryable {
		t.Fatalf("a disconnected request might already own a probe: %+v %v", result, err)
	}
}

func TestConfirmationEndpointSmokeDoesNotReplaceTheLiveSocket(t *testing.T) {
	directory, err := os.MkdirTemp("", "pdp-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(directory) })
	socket := filepath.Join(directory, "probe.sock")
	closeProbe, err := Listen(t.Context(), socket, nil, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	if err := Smoke(t.Context(), socket); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(directory)
	if err != nil || len(entries) != 1 || entries[0].Name() != "probe.sock" {
		t.Fatalf("smoke left unexpected directory entries: %v, %v", entries, err)
	}
	if err := Check(t.Context(), socket); err != nil {
		t.Fatalf("live confirmation RPC is unavailable: %v", err)
	}
	closeProbe()
	if err := Check(t.Context(), socket); err == nil {
		t.Fatal("readiness accepted a stale socket")
	}
}
