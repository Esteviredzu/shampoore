package relay

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDecoyResponseCarriesValidators(t *testing.T) {
	s := New("")
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/missing", nil)
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d", rec.Code)
	}
	if rec.Header().Get("ETag") == "" || rec.Header().Get("Last-Modified") == "" {
		t.Fatal("decoy response has no cache validators")
	}
	if strings.Contains(rec.Body.String(), "404 page not found") {
		t.Fatalf("plaintext Go 404 leaked: %q", rec.Body.String())
	}
}

func TestDecoyResponseJSONForAPI(t *testing.T) {
	s := New("")
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/unknown", nil)
	req.Header.Set("Accept", "application/json")
	s.ServeHTTP(rec, req)
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Fatalf("content type = %q", got)
	}
	if !strings.Contains(rec.Body.String(), `"error":"not_found"`) {
		t.Fatalf("body = %q", rec.Body.String())
	}
}

func TestDecoySPAFallbackForUnknownRoute(t *testing.T) {
	dir := writeDecoySite(t, map[string]string{
		"index.html": "<html>spa</html>",
	})
	s := New("")
	s.SetDecoyDir(dir)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/dashboard/settings", nil)
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "spa") {
		t.Fatalf("spa fallback = %d %q", rec.Code, rec.Body.String())
	}
}

func TestDecoyETagReturnsNotModified(t *testing.T) {
	s := New("")
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/missing", nil)
	s.ServeHTTP(rec, req)
	etag := rec.Header().Get("ETag")

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/missing", nil)
	req.Header.Set("If-None-Match", etag)
	s.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotModified {
		t.Fatalf("status = %d, want 304", rec.Code)
	}
}
