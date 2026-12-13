package nodeagent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestRulesSyncDownloadsAndReloads(t *testing.T) {
	artifact := []byte("SHRL-artifact-bytes")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if r.URL.Query().Get("name") == "" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"rules": map[string]string{"ads": "abc123"},
			})
			return
		}
		if r.Header.Get("If-None-Match") == `"abc123"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"abc123"`)
		_, _ = w.Write(artifact)
	}))
	defer srv.Close()

	dir := t.TempDir()
	ctrl := &fakeControl{}
	sync := NewRulesSync(ruleSyncConfig{
		Dir:    dir,
		URL:    srv.URL + "/api/node/rules",
		Secret: "secret",
	}, ctrl)

	changed, err := sync.Sync(context.Background())
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	if !changed {
		t.Fatal("first sync reported no change")
	}
	data, err := os.ReadFile(filepath.Join(dir, "ads.shrules"))
	if err != nil {
		t.Fatalf("artifact missing: %v", err)
	}
	if string(data) != string(artifact) {
		t.Fatalf("artifact = %q", data)
	}
	if ctrl.reloads != 1 {
		t.Fatalf("reloads = %d, want 1", ctrl.reloads)
	}

	changed, err = sync.Sync(context.Background())
	if err != nil {
		t.Fatalf("second sync: %v", err)
	}
	if changed {
		t.Fatal("unchanged rules reported a change")
	}
	if ctrl.reloads != 1 {
		t.Fatalf("reloads after no-op sync = %d", ctrl.reloads)
	}
}

func TestRulesSyncRemovesStaleArtifacts(t *testing.T) {
	stale := filepath.Join(t.TempDir(), "stale.shrules")
	dir := filepath.Dir(stale)
	if err := os.WriteFile(stale, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"rules": map[string]string{}})
	}))
	defer srv.Close()

	sync := NewRulesSync(ruleSyncConfig{Dir: dir, URL: srv.URL, Secret: "s"}, &fakeControl{})
	if _, err := sync.Sync(context.Background()); err != nil {
		t.Fatalf("sync: %v", err)
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatal("stale artifact survived the sync")
	}
}

func TestRulesSyncRejectsBadNames(t *testing.T) {
	if validRuleName("../escape") {
		t.Fatal("path traversal name was accepted")
	}
	if validRuleName("") || validRuleName("with/slash") {
		t.Fatal("invalid name was accepted")
	}
	if !validRuleName("category-ads-all") {
		t.Fatal("a normal name was rejected")
	}
}

func TestRulesSyncDisabledWithoutConfig(t *testing.T) {
	sync := NewRulesSync(ruleSyncConfig{}, nil)
	if _, err := sync.Sync(context.Background()); err == nil {
		t.Fatal("unconfigured sync did not report an error")
	}
}

func TestRulesSyncUnauthorized(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusUnauthorized)
	}))
	defer srv.Close()
	sync := NewRulesSync(ruleSyncConfig{Dir: t.TempDir(), URL: srv.URL, Secret: "bad"}, nil)
	if _, err := sync.Sync(context.Background()); err == nil {
		t.Fatal("unauthorized response was accepted")
	}
}

func TestRulesSyncReportsFetchError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("name") == "" {
			_ = json.NewEncoder(w).Encode(map[string]any{"rules": map[string]string{"a": "d1"}})
			return
		}
		http.Error(w, fmt.Sprintf("boom"), http.StatusInternalServerError)
	}))
	defer srv.Close()
	sync := NewRulesSync(ruleSyncConfig{Dir: t.TempDir(), URL: srv.URL, Secret: "s"}, nil)
	if _, err := sync.Sync(context.Background()); err == nil {
		t.Fatal("fetch failure was swallowed")
	}
}
