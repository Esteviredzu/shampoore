package stealth

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestServerGuardETagStaticModTimeAndJSON(t *testing.T) {
	modTime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	guard := NewServerGuard(ServerGuardConfig{StaticModTime: modTime})
	first := httptest.NewRecorder()
	guard.ServeDecoy(first, httptest.NewRequest(http.MethodGet, "/missing", nil), http.StatusNotFound)
	if first.Header().Get("ETag") == "" || first.Header().Get("Last-Modified") != modTime.Format(http.TimeFormat) {
		t.Fatalf("missing/stale validators: %#v", first.Header())
	}
	second := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/missing", nil)
	req.Header.Set("If-None-Match", first.Header().Get("ETag"))
	guard.ServeDecoy(second, req, http.StatusNotFound)
	if second.Code != http.StatusNotModified {
		t.Fatalf("conditional status = %d", second.Code)
	}

	jsonRec := httptest.NewRecorder()
	jsonReq := httptest.NewRequest(http.MethodGet, "/api/unknown", nil)
	guard.ServeDecoy(jsonRec, jsonReq, http.StatusNotFound)
	if !strings.HasPrefix(jsonRec.Header().Get("Content-Type"), "application/json") || !strings.Contains(jsonRec.Body.String(), `"error":"not_found"`) {
		t.Fatalf("unexpected API decoy: %q, %q", jsonRec.Header().Get("Content-Type"), jsonRec.Body.String())
	}
}

func TestServerGuardSPAFallbackAndHeaderScrubbing(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "index.html"), []byte("<html>app</html>"), 0600); err != nil {
		t.Fatal(err)
	}
	guard := NewServerGuard(ServerGuardConfig{DecoyDir: dir})
	rec := httptest.NewRecorder()
	guard.ServeDecoy(rec, httptest.NewRequest(http.MethodGet, "/dashboard", nil), http.StatusNotFound)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "app") {
		t.Fatalf("SPA fallback = %d %q", rec.Code, rec.Body.String())
	}

	handler := guard.Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Server", "leak")
		w.Header().Set("X-Powered-By", "leak")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ok", nil))
	if rec.Header().Get("Server") != "" || rec.Header().Get("X-Powered-By") != "" {
		t.Fatalf("service headers leaked: %#v", rec.Header())
	}
	if rec.Body.String() != "ok" {
		t.Fatalf("body = %q", rec.Body.String())
	}
}

func TestServerGuardDecoysWebSocketUpgradeFailure(t *testing.T) {
	guard := NewServerGuard(ServerGuardConfig{UpgradePaths: []string{"/ws"}})
	handler := guard.Wrap(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Fatal("non-upgrade request reached websocket handler")
	}))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ws", nil))
	if rec.Code != http.StatusNotFound || strings.Contains(rec.Body.String(), "Bad Request") {
		t.Fatalf("upgrade probe leaked implementation response: %d %q", rec.Code, rec.Body.String())
	}
}
