package panel

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/geofilter"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/shrules"
)

func TestToggleProfileWithCatalogUsesArtifact(t *testing.T) {
	api, rulesDir := unifiedTestAPI(t)

	writeRuleProfile(t, rulesDir, "ads", "block domain:ads.example")
	if err := api.filter.LoadDir(rulesDir); err != nil {
		t.Fatalf("load: %v", err)
	}
	if _, _, err := api.compileRule(t.Context(), "ads", []string{"block domain:ads.example"}, api.filter.Action()); err != nil {
		t.Fatalf("compile: %v", err)
	}
	if _, err := os.Stat(filepath.Join(rulesDir, "ads.shrules")); err != nil {
		t.Fatalf("artifact was not written: %v", err)
	}

	h := api.Handler()
	rec := perform(h, http.MethodPost, "/api/rules/ads/disable", "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("disable = %d: %s", rec.Code, rec.Body.String())
	}
	rec = perform(h, http.MethodPost, "/api/rules/ads/enable", "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("enable = %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), `profile \"\"`) {
		t.Fatalf("error mentions an empty profile name: %s", rec.Body.String())
	}
}

func TestUpdateRuleEditsTextAndRecompiles(t *testing.T) {
	api, store, rulesDir := newUnifiedTestAPI(t)
	writeRuleProfile(t, rulesDir, "p", "block domain:old.example")
	if err := api.filter.LoadDir(rulesDir); err != nil {
		t.Fatalf("load: %v", err)
	}
	node, err := store.CreateNode(t.Context(), panelstore.Node{
		Name: "exit-1", SSHHost: "127.0.0.1", IsExit: true, NodeSecret: "secret-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.SetGeoRuleNodes(t.Context(), "p", []int64{node.ID}); err != nil {
		t.Fatal(err)
	}

	h := api.Handler()
	body := `{"text":"block domain:new.example\nbypass 10.0.0.0/8\n","exit_node_ids":[` + itoa(node.ID) + `]}`
	rec := perform(h, http.MethodPut, "/api/rules/p", body, authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("update = %d: %s", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp["compile_error"] != nil {
		t.Fatalf("compile error: %v", resp["compile_error"])
	}

	data, err := os.ReadFile(filepath.Join(rulesDir, "p.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "new.example") || strings.Contains(string(data), "old.example") {
		t.Fatalf("text was not replaced: %q", data)
	}

	if got := api.filter.Decide(geofilter.Query{Host: "new.example"}); got.Action != geofilter.ActionBlock {
		t.Fatalf("new rule is not live: %+v", got)
	}

	if _, err := os.Stat(filepath.Join(rulesDir, "p.shrules")); err != nil {
		t.Fatalf("artifact was not rewritten: %v", err)
	}
}

func TestUpdateRuleRejectsInvalidText(t *testing.T) {
	api, rulesDir := unifiedTestAPI(t)
	writeRuleProfile(t, rulesDir, "p", "block domain:ok.example")
	if err := api.filter.LoadDir(rulesDir); err != nil {
		t.Fatal(err)
	}
	h := api.Handler()
	rec := perform(h, http.MethodPut, "/api/rules/p", `{"text":"block geosite:x@ads"}`, authRequest())
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", rec.Code, rec.Body.String())
	}

	data, err := os.ReadFile(filepath.Join(rulesDir, "p.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "ok.example") {
		t.Fatalf("rejected edit damaged the profile: %q", data)
	}
}

func TestUpdateRuleRequiresText(t *testing.T) {
	api, rulesDir := unifiedTestAPI(t)
	writeRuleProfile(t, rulesDir, "p", "block domain:x.example")
	if err := api.filter.LoadDir(rulesDir); err != nil {
		t.Fatal(err)
	}
	h := api.Handler()
	rec := perform(h, http.MethodPut, "/api/rules/p", `{"text":"   "}`, authRequest())
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}

func TestRulesPageHasNoManualApplyButtons(t *testing.T) {
	html, err := os.ReadFile("static/index.html")
	if err != nil {
		t.Fatal(err)
	}
	for _, banned := range []string{"btn-apply-georules", "btn-refresh-georules", "btn-add-georule-url"} {
		if strings.Contains(string(html), banned) {
			t.Errorf("rules page still exposes %q", banned)
		}
	}
	if !strings.Contains(string(html), "btn-add-georule") {
		t.Error("add button is missing")
	}
}

func TestToggleGeositeProfileDoesNotNeedCatalog(t *testing.T) {
	api, rulesDir := unifiedTestAPI(t)

	if err := os.WriteFile(filepath.Join(rulesDir, "ads.txt"),
		[]byte("block geosite:category-ads-all\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	art, err := shrules.CompileText("ads", "block domain:ads.example", geofilter.ActionBlock, nil)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := shrules.WriteArtifact(&buf, art.DefaultAction, art.Rules); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rulesDir, "ads.shrules"), buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rulesDir, "rules.state.json"), []byte(`{"ads": false}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := api.filter.LoadDir(rulesDir); err != nil {
		t.Fatalf("load: %v", err)
	}

	h := api.Handler()
	for _, action := range []string{"enable", "disable", "enable"} {
		rec := perform(h, http.MethodPost, "/api/rules/ads/"+action, "", authRequest())
		if rec.Code != http.StatusOK {
			t.Fatalf("%s = %d: %s", action, rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), "requires a compiled catalog") {
			t.Fatalf("%s tried to compile catalog text: %s", action, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), `profile \"\"`) {
			t.Fatalf("%s reported an empty profile name: %s", action, rec.Body.String())
		}
	}
}
