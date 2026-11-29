package environmentprobe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"syscall"
	"time"

	"github.com/koltsovdev/pandbox/internal/environment"
)

const (
	rpcPath   = "/confirm-environment"
	readyPath = "/ready"
)

// Listen starts the private confirmation RPC under the installation lease.
func Listen(ctx context.Context, socket string, manager *Manager, logger *slog.Logger) (func(), error) {
	if info, err := os.Lstat(socket); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, errors.New("environment confirmation socket path is occupied")
		}
		// Manager holds the installation lease before calling Listen.
		if err := os.Remove(socket); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	if err != nil {
		return nil, err
	}
	// A previous Manager may close after another has rebound the path.
	// Only startup under the installation lease unlinks sockets.
	listener.SetUnlinkOnClose(false)
	if err := os.Chmod(socket, 0o600); err != nil {
		listener.Close()
		// Startup still owns the lease and this socket.
		_ = os.Remove(socket)
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+readyPath, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST "+rpcPath, func(w http.ResponseWriter, r *http.Request) {
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		decoder.DisallowUnknownFields()
		var req environment.ProbeRequest
		if err := decoder.Decode(&req); err != nil || decoder.Decode(new(any)) != io.EOF {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(manager.Confirm(r.Context(), req))
	})
	server := &http.Server{
		Handler: mux, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Minute,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("Environment confirmation listener failed", "error", err)
		}
	}()
	return func() { _ = server.Close() }, nil
}

func unixClient(socket string) *http.Client {
	dial := &net.Dialer{Timeout: 3 * time.Second}
	return &http.Client{Transport: &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dial.DialContext(ctx, "unix", socket)
		},
	}}
}

func Client(socket string) func(context.Context, environment.ProbeRequest) (environment.ProbeResult, error) {
	client := unixClient(socket)
	return func(ctx context.Context, req environment.ProbeRequest) (environment.ProbeResult, error) {
		body, err := json.Marshal(req)
		if err != nil {
			return environment.ProbeResult{}, err
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://manager"+rpcPath, bytes.NewReader(body))
		if err != nil {
			return environment.ProbeResult{}, err
		}
		request.Header.Set("Content-Type", "application/json")
		response, err := client.Do(request)
		if err != nil {
			var networkError *net.OpError
			if errors.As(err, &networkError) && networkError.Op == "dial" && ctx.Err() == nil &&
				(networkError.Timeout() || errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ECONNREFUSED)) {
				result := unavailable()
				result.Retryable = true // No request reached the Manager.
				return result, nil
			}
			return environment.ProbeResult{}, err
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			return environment.ProbeResult{}, errors.New("environment confirmation RPC was rejected")
		}
		var result environment.ProbeResult
		err = json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&result)
		return result, err
	}
}
