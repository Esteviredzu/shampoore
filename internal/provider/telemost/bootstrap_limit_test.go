package telemost

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func withAPIBase(t *testing.T, base string) {
	t.Helper()
	old := apiBase
	apiBase = base
	t.Cleanup(func() { apiBase = old })
}

func TestFetchConnectionDoesNotLeakResponseBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `{"credentials":"leaked-secret","peer_id":"peer"}`)
	}))
	defer server.Close()
	withAPIBase(t, server.URL)

	cfg := DefaultConfig()
	cfg.ConferenceLink = "https://telemost.yandex.ru/j/abc123"
	_, err := fetchConnection(context.Background(), server.Client(), "inst", &cfg, cfg.ConferenceLink)
	if err == nil {
		t.Fatal("non-200 bootstrap response was accepted")
	}
	if strings.Contains(err.Error(), "leaked-secret") || strings.Contains(err.Error(), "credentials") {
		t.Fatalf("bootstrap error leaks response body: %v", err)
	}
}

func TestFetchConnectionRejectsOversizedBody(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.CopyN(w, strings.NewReader(strings.Repeat("x", maxBootstrapResponseBytes+1)), int64(maxBootstrapResponseBytes+1))
	}))
	defer server.Close()
	withAPIBase(t, server.URL)

	cfg := DefaultConfig()
	cfg.ConferenceLink = "https://telemost.yandex.ru/j/abc123"
	_, err := fetchConnection(context.Background(), server.Client(), "inst", &cfg, cfg.ConferenceLink)
	if err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("oversized bootstrap response = %v, want size error", err)
	}
}
