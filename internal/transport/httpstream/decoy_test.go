package httpstream

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/net/stealth"
)

func TestDecoyResponseIsHTMLOrJSON(t *testing.T) {
	cases := []struct {
		name        string
		path        string
		accept      string
		wantType    string
		wantContent string
	}{
		{"html", "/missing", "text/html", "text/html", "<!doctype html>"},
		{"json", "/api/missing", "application/json", "application/json", `"error":"not_found"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			req.Header.Set("Accept", tc.accept)
			stealth.NewServerGuard(stealth.ServerGuardConfig{}).ServeDecoy(rec, req, http.StatusNotFound)
			if rec.Code != http.StatusNotFound {
				t.Fatalf("status = %d", rec.Code)
			}
			if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, tc.wantType) {
				t.Fatalf("content type = %q", got)
			}
			if !strings.Contains(rec.Body.String(), tc.wantContent) {
				t.Fatalf("body = %q", rec.Body.String())
			}
			if rec.Header().Get("ETag") == "" || rec.Header().Get("Last-Modified") == "" {
				t.Fatal("decoy response has no validators")
			}
		})
	}
}

func TestDecoyResponseETagReturnsNotModified(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/missing", nil)
	stealth.NewServerGuard(stealth.ServerGuardConfig{}).ServeDecoy(rec, req, http.StatusNotFound)
	etag := rec.Header().Get("ETag")
	if etag == "" {
		t.Fatal("no etag")
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/missing", nil)
	req.Header.Set("If-None-Match", etag)
	stealth.NewServerGuard(stealth.ServerGuardConfig{}).ServeDecoy(rec, req, http.StatusNotFound)
	if rec.Code != http.StatusNotModified {
		t.Fatalf("status = %d, want 304", rec.Code)
	}
}

func TestParseRangeOffset(t *testing.T) {
	cases := []struct {
		header string
		total  int64
		start  int64
		end    int64
		ok     bool
	}{
		{"", 100, 0, 0, false},
		{"bytes=10-", 100, 10, 99, true},
		{"bytes=10-20", 100, 10, 20, true},
		{"bytes=0-", 100, 0, 99, true},
		{"bytes=100-", 100, 0, 0, false},
		{"items=0-1", 100, 0, 0, false},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		if tc.header != "" {
			req.Header.Set("Range", tc.header)
		}
		start, end, ok := parseRangeOffset(req, tc.total)
		if ok != tc.ok || start != tc.start || end != tc.end {
			t.Fatalf("%q: got (%d,%d,%v), want (%d,%d,%v)", tc.header, start, end, ok, tc.start, tc.end, tc.ok)
		}
	}
}
