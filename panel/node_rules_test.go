package panel

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/geofilter"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

func nodeRulesTestAPI(t *testing.T) (*API, *panelstore.Store, panelstore.Node, string) {
	t.Helper()
	api, store, _, dir := newControlTestAPI(t)
	rulesDir := filepath.Join(dir, "rules")
	if err := os.MkdirAll(rulesDir, 0o755); err != nil {
		t.Fatal(err)
	}
	api.rulesDir = rulesDir
	api.filter = geofilter.NewFilter(geofilter.ActionBlock)

	node, err := store.CreateNode(context.Background(), panelstore.Node{
		Name: "exit-1", SSHHost: "127.0.0.1", IsExit: true, NodeSecret: "node-secret-1",
	})
	if err != nil {
		t.Fatalf("create node: %v", err)
	}
	return api, store, node, rulesDir
}

func writeRuleProfile(t *testing.T, dir, name, text string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name+".txt"), []byte(text+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	state := map[string]bool{}
	statePath := filepath.Join(dir, "rules.state.json")
	if data, err := os.ReadFile(statePath); err == nil {
		_ = json.Unmarshal(data, &state)
	}
	state[name] = true
	payload, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(statePath, payload, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestNodeRulesListsAndServesArtifacts(t *testing.T) {
	api, _, node, rulesDir := nodeRulesTestAPI(t)
	writeRuleProfile(t, rulesDir, "ads", "block 10.0.0.0/8")
	if err := api.filter.LoadDir(rulesDir); err != nil {
		t.Fatalf("load rules: %v", err)
	}
	h := api.PublicHandler()

	req := httptest.NewRequest(http.MethodGet, "/api/node/rules", nil)
	req.Header.Set("Authorization", "Bearer node-secret-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("list = %d: %s", rec.Code, rec.Body.String())
	}
	var listing struct {
		Rules map[string]string `json:"rules"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listing); err != nil {
		t.Fatal(err)
	}
	if _, ok := listing.Rules["ads"]; !ok {
		t.Fatalf("ads missing from listing: %v", listing.Rules)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/node/rules?name=ads", nil)
	req.Header.Set("Authorization", "Bearer node-secret-1")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("fetch = %d: %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Content-Type") != "application/octet-stream" {
		t.Fatalf("content type = %q", rec.Header().Get("Content-Type"))
	}
	if !strings.HasPrefix(string(rec.Body.Bytes()), "SHRL") {
		t.Fatalf("artifact is not a .shrules payload")
	}
	etag := rec.Header().Get("ETag")
	if etag == "" {
		t.Fatal("missing ETag")
	}

	req = httptest.NewRequest(http.MethodGet, "/api/node/rules?name=ads", nil)
	req.Header.Set("Authorization", "Bearer node-secret-1")
	req.Header.Set("If-None-Match", etag)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotModified {
		t.Fatalf("conditional fetch = %d, want 304", rec.Code)
	}
	_ = node
}

func TestNodeRulesRequiresSecret(t *testing.T) {
	api, _, _, _ := nodeRulesTestAPI(t)
	h := api.PublicHandler()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/node/rules", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
}

func TestNodeRulesRejectsUnboundRule(t *testing.T) {
	api, store, node, rulesDir := nodeRulesTestAPI(t)
	writeRuleProfile(t, rulesDir, "ads", "block 10.0.0.0/8")
	if err := api.filter.LoadDir(rulesDir); err != nil {
		t.Fatal(err)
	}

	other, err := store.CreateNode(context.Background(), panelstore.Node{
		Name: "exit-2", SSHHost: "127.0.0.1", IsExit: true, NodeSecret: "node-secret-2",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.SetGeoRuleNodes(context.Background(), "ads", []int64{other.ID}); err != nil {
		t.Fatal(err)
	}

	h := api.PublicHandler()
	req := httptest.NewRequest(http.MethodGet, "/api/node/rules?name=ads", nil)
	req.Header.Set("Authorization", "Bearer node-secret-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403 for node %d", rec.Code, node.ID)
	}
}

func TestCatalogStateDefaults(t *testing.T) {
	api, _, _, _ := nodeRulesTestAPI(t)
	h := api.Handler()

	rec := perform(h, http.MethodGet, "/api/catalog", "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("catalog = %d: %s", rec.Code, rec.Body.String())
	}
	var state catalogState
	if err := json.Unmarshal(rec.Body.Bytes(), &state); err != nil {
		t.Fatal(err)
	}
	if state.SiteURL == "" || state.IPURL == "" {
		t.Fatalf("catalog URLs are not configured: %+v", state)
	}
}

func TestCatalogUpdateRejectsBadURL(t *testing.T) {
	api, _, _, _ := nodeRulesTestAPI(t)
	h := api.Handler()
	rec := perform(h, http.MethodPut, "/api/catalog", `{"site_url":"file:///etc/passwd"}`, authRequest())
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}

func TestCatalogUpdateAcceptsValidURL(t *testing.T) {
	api, _, _, _ := nodeRulesTestAPI(t)
	h := api.Handler()
	rec := perform(h, http.MethodPut, "/api/catalog",
		`{"site_url":"https://example.com/geosite.dat","ip_url":"https://example.com/geoip.dat"}`, authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body.String())
	}
	state := api.catalogs.state()
	if state.SiteURL != "https://example.com/geosite.dat" {
		t.Fatalf("site url = %q", state.SiteURL)
	}
}
