//go:build toolintegration

package tools

import (
	"bytes"
	"context"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The only external seam is npm's supported registry configuration. The real
// freeze invokes the installed npm twice in independently allocated directories.
// Lock-only resolution needs a tiny packument, never a heavyweight distribution.
func testCodexFreezeUsesCanonicalPackageMetadata(t *testing.T) {
	if _, err := exec.LookPath("npm"); err != nil {
		t.Fatal("required packaged npm unavailable", err)
	}
	checksum := sha512.Sum512([]byte("tiny metadata-only fixture"))
	integrity := "sha512-" + base64.StdEncoding.EncodeToString(checksum[:])
	var distributions atomic.Int32
	var registry *httptest.Server
	registry = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(strings.ToLower(r.URL.Path), "/@openai") {
			if r.URL.Path == "/codex.tgz" {
				distributions.Add(1)
			}
			http.Error(w, "distribution acquisition is not part of freezing", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"name": "@openai/codex", "dist-tags": map[string]string{"latest": "0.154.0"}, "versions": map[string]any{"0.154.0": map[string]any{"name": "@openai/codex", "version": "0.154.0", "dist": map[string]string{"tarball": registry.URL + "/codex.tgz", "integrity": integrity}}}})
	}))
	defer registry.Close()
	config := filepath.Join(t.TempDir(), "npmrc")
	if err := os.WriteFile(config, nil, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("npm_config_registry", registry.URL)
	t.Setenv("npm_config_userconfig", config)
	t.Setenv("npm_config_cache", t.TempDir())
	t.Setenv("npm_config_audit", "false")
	t.Setenv("npm_config_fund", "false")
	t.Setenv("npm_config_update_notifier", "false")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	a := Artifact{Tool: "codex", Version: "0.154.0", SourceURL: registry.URL + "/codex.tgz", Integrity: integrity, Platform: "linux/amd64", RecipeRevision: CurrentRecipeRevision}
	b := BuildxBuilder{}
	first, err := b.PrepareBuildInput(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	second, err := b.PrepareBuildInput(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first, second) {
		t.Fatalf("independent npm freezes changed locked inputs:\n%s\n%s", first, second)
	}
	if bytes.Contains(first, []byte("pandbox-tool-input-")) || !bytes.Contains(first, []byte(`"name": "pandbox-codex-bundle"`)) {
		t.Fatalf("random freeze directory leaked into lock: %s", first)
	}
	prerequisite := "sha256:" + strings.Repeat("a", 64)
	a.BuildInput = first
	a.BuildInputDigest = sha256Hex(first)
	firstKey, err := codexDependencyKey(a, prerequisite)
	if err != nil {
		t.Fatal(err)
	}
	a.BuildInput = second
	a.BuildInputDigest = sha256Hex(second)
	secondKey, err := codexDependencyKey(a, prerequisite)
	if err != nil || firstKey != secondKey {
		t.Fatalf("same npm release did not preserve cache identity: %s %s %v", firstKey, secondKey, err)
	}
	a.Integrity = "sha512-wrong"
	_, err = b.PrepareBuildInput(ctx, a)
	var classified *ClassifiedError
	if !errors.As(err, &classified) || classified.Code != "codex_lock_mismatch" {
		t.Fatalf("changed upstream integrity was accepted: %v", err)
	}
	if distributions.Load() != 0 {
		t.Fatalf("metadata-only freeze acquired %d distributions", distributions.Load())
	}
	t.Logf("canonical npm freeze: equal lock bytes and dependency key=%s across two fresh directories; integrity mismatch rejected", firstKey)
}
