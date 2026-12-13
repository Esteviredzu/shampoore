package panel

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/geofilter"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

func unifiedTestAPI(t *testing.T) (*API, string) {
	t.Helper()
	api, _, rulesDir := newUnifiedTestAPI(t)
	api.filter = geofilter.NewFilter(geofilter.ActionBlock)
	return api, rulesDir
}

func newUnifiedTestAPI(t *testing.T) (*API, *panelstore.Store, string) {
	t.Helper()
	api, store, rulesDir := newGeoTestAPI(t)
	api.filter = geofilter.NewFilter(geofilter.ActionBlock)
	return api, store, rulesDir
}

func TestAddRuleAcceptsUnifiedRuleText(t *testing.T) {
	api, rulesDir := unifiedTestAPI(t)
	h := api.Handler()

	body := `{
		"name": "mixed",
		"text": "block domain:ads.example\nbypass .ru\nblock 10.0.0.0/8\n"
	}`
	rec := perform(h, http.MethodPost, "/api/rules", body, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create = %d: %s", rec.Code, rec.Body.String())
	}

	rec = perform(h, http.MethodGet, "/api/rules", "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("list = %d: %s", rec.Code, rec.Body.String())
	}
	var rules []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &rules); err != nil {
		t.Fatal(err)
	}
	if len(rules) != 1 {
		t.Fatalf("rules = %d, want 1", len(rules))
	}
	if got, _ := rules[0]["count"].(float64); got != 3 {
		t.Fatalf("count = %v, want 3", rules[0]["count"])
	}
	lines, _ := rules[0]["lines"].([]any)
	if len(lines) != 3 {
		t.Fatalf("lines = %v", rules[0]["lines"])
	}
	_ = rulesDir
}

func TestAddRuleRejectsInvalidText(t *testing.T) {
	api, _ := unifiedTestAPI(t)
	h := api.Handler()

	rec := perform(h, http.MethodPost, "/api/rules",
		`{"name":"bad","text":"block geosite:google@ads\n"}`, authRequest())
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid rule text = %d, want 400: %s", rec.Code, rec.Body.String())
	}

	rec = perform(h, http.MethodGet, "/api/rules", "", authRequest())
	var rules []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &rules); err != nil {
		t.Fatal(err)
	}
	for _, rule := range rules {
		if rule["name"] == "bad" {
			t.Fatal("invalid profile was persisted")
		}
	}
}

func TestAddRuleKeepsLegacyCIDRField(t *testing.T) {
	api, _ := unifiedTestAPI(t)
	h := api.Handler()

	rec := perform(h, http.MethodPost, "/api/rules",
		`{"name":"legacy","cidrs":["5.5.0.0/16","2.56.24.0/22"]}`, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("legacy create = %d: %s", rec.Code, rec.Body.String())
	}
	rec = perform(h, http.MethodGet, "/api/rules", "", authRequest())
	var rules []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &rules); err != nil {
		t.Fatal(err)
	}
	if len(rules) != 1 || rules[0]["name"] != "legacy" {
		t.Fatalf("rules = %v", rules)
	}
	if got, _ := rules[0]["count"].(float64); got != 2 {
		t.Fatalf("count = %v, want 2", rules[0]["count"])
	}
}

func TestAddRuleTextWinsOverCIDRs(t *testing.T) {
	api, _ := unifiedTestAPI(t)
	h := api.Handler()
	rec := perform(h, http.MethodPost, "/api/rules",
		`{"name":"both","text":"block domain:example.com\n","cidrs":["10.0.0.0/8"]}`, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create = %d: %s", rec.Code, rec.Body.String())
	}
	rec = perform(h, http.MethodGet, "/api/rules", "", authRequest())
	var rules []map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &rules); err != nil {
		t.Fatal(err)
	}
	if len(rules) != 1 {
		t.Fatalf("rules = %v", rules)
	}
	lines, _ := rules[0]["lines"].([]any)
	if len(lines) != 1 || !strings.Contains(lines[0].(string), "domain:example.com") {
		t.Fatalf("lines = %v, want only the text rule", lines)
	}
}

func TestParseGeoRuleListAcceptsSelectors(t *testing.T) {
	out, err := parseGeoRuleList([]byte("# comment\n1.2.3.0/24\nblock domain:ads.example\ndomain:example.org\n"))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(out) != 3 {
		t.Fatalf("out = %v, want 3", out)
	}
	if out[0] != "1.2.3.0/24" {
		t.Errorf("cidr = %q", out[0])
	}
	if !strings.Contains(out[1], "ads.example") {
		t.Errorf("domain rule = %q", out[1])
	}
}

func TestParseGeoRuleListRejectsHTML(t *testing.T) {
	if _, err := parseGeoRuleList([]byte("<!doctype html><html></html>")); err == nil {
		t.Fatal("HTML page must be rejected")
	}
}

func TestParseGeoRuleListRejectsBadLine(t *testing.T) {
	if _, err := parseGeoRuleList([]byte("block geosite:x@ads\n")); err == nil {
		t.Fatal("unsupported attribute syntax must be rejected")
	}
}
