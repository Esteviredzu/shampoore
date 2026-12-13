package mobile

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func decodeResult(t *testing.T, raw string) RuleCompileResult {
	t.Helper()
	var out RuleCompileResult
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		t.Fatalf("decode %q: %v", raw, err)
	}
	return out
}

func TestCompileRuleTextLocal(t *testing.T) {
	dir := t.TempDir()
	raw := CompileRuleText("local", "block domain:ads.example\nbypass 10.0.0.0/8", dir)
	res := decodeResult(t, raw)
	if !res.OK {
		t.Fatalf("compile failed: %s", res.Error)
	}
	if res.Rules != 2 {
		t.Fatalf("rules = %d, want 2", res.Rules)
	}
	data, err := os.ReadFile(filepath.Join(dir, "local.shrules"))
	if err != nil {
		t.Fatalf("artifact missing: %v", err)
	}
	if len(data) == 0 {
		t.Fatal("empty artifact")
	}
}

func TestCompileRuleTextNeedsCatalog(t *testing.T) {
	ClearRuleCatalogs()
	raw := CompileRuleText("ads", "block geosite:category-ads-all", t.TempDir())
	res := decodeResult(t, raw)
	if res.OK || !res.NeedsDat {
		t.Fatalf("expected NeedsDat, got %+v", res)
	}
}

func TestCompileRuleTextRejectsBadSyntax(t *testing.T) {
	raw := CompileRuleText("bad", "block geosite:x@ads", t.TempDir())
	res := decodeResult(t, raw)
	if res.OK || res.Error == "" {
		t.Fatalf("invalid syntax was accepted: %+v", res)
	}
}

func TestImportCompiledRulesValidates(t *testing.T) {
	dir := t.TempDir()
	raw := ImportCompiledRules("imported", []byte("not an artifact"), dir)
	res := decodeResult(t, raw)
	if res.OK {
		t.Fatal("garbage was imported as an artifact")
	}

	compiled := CompileRuleText("src", "block domain:x.example", dir)
	if !decodeResult(t, compiled).OK {
		t.Fatal("compile failed")
	}
	data, err := os.ReadFile(filepath.Join(dir, "src.shrules"))
	if err != nil {
		t.Fatal(err)
	}
	raw = ImportCompiledRules("copy", data, dir)
	if res := decodeResult(t, raw); !res.OK {
		t.Fatalf("valid artifact was rejected: %s", res.Error)
	}
	if _, err := os.Stat(filepath.Join(dir, "copy.shrules")); err != nil {
		t.Fatal("imported artifact is missing")
	}
}

func TestRuleCatalogStatus(t *testing.T) {
	ClearRuleCatalogs()
	raw := RuleCatalogStatus()
	var status map[string]any
	if err := json.Unmarshal([]byte(raw), &status); err != nil {
		t.Fatal(err)
	}
	if status["geosite_bytes"].(float64) != 0 {
		t.Fatal("catalogs were not cleared")
	}
}

func TestSanitizeRuleName(t *testing.T) {
	cases := map[string]string{
		"ads":           "ads",
		"../escape":     "_escape",
		"with/slash":    "with_slash",
		"":              "rule",
		" space name  ": "space name",
	}
	for in, want := range cases {
		if got := sanitizeRuleName(in); got != want {
			t.Errorf("sanitizeRuleName(%q) = %q, want %q", in, got, want)
		}
	}
}
