package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/shrules"
)

func TestHumanBytesUsesTheCorrectSuffix(t *testing.T) {
	cases := []struct {
		bytes int64
		want  string
	}{
		{0, "0 B"},
		{512, "512 B"},
		{2048, "2.0 KiB"},
		{11_845_000, "11.3 MiB"},
		{16_700_000, "15.9 MiB"},
		{2 << 30, "2.0 GiB"},
		{3 << 40, "3.0 TiB"},
	}
	for _, tc := range cases {
		if got := humanBytes(tc.bytes); got != tc.want {
			t.Errorf("humanBytes(%d) = %q, want %q", tc.bytes, got, tc.want)
		}
	}
}

func TestHumanRateUsesTheCorrectSuffix(t *testing.T) {
	cases := []struct {
		bps  int64
		want string
	}{
		{0, "-"},
		{-5, "-"},
		{512, "512 B/s"},
		{2048, "2.0 KiB/s"},
		{11_845_000, "11.3 MiB/s"},
		{2 << 30, "2.0 GiB/s"},
	}
	for _, tc := range cases {
		if got := humanRate(tc.bps); got != tc.want {
			t.Errorf("humanRate(%d) = %q, want %q", tc.bps, got, tc.want)
		}
	}
}

func TestRulesCompileWritesArtifact(t *testing.T) {
	dir := t.TempDir()
	in := filepath.Join(dir, "rules.txt")
	if err := os.WriteFile(in, []byte("bypass 10.0.0.0/8\nblock domain:ads.example\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "rules.shrules")
	if code := cmdRulesCompile([]string{"--in", in, "--out", out, "--catalog", dir}); code != 0 {
		t.Fatalf("rules compile = %d", code)
	}

	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read artifact: %v", err)
	}
	art, err := shrules.ReadArtifact(bytesReader(data))
	if err != nil {
		t.Fatalf("artifact is not readable: %v", err)
	}
	if len(art.Rules) != 2 {
		t.Fatalf("artifact rules = %d, want 2", len(art.Rules))
	}
	if art.DefaultAction != shrules.ActionProxy {
		t.Fatalf("default action = %q, want proxy", art.DefaultAction)
	}
}

func TestRulesCompileRequiresCatalogOnlyForReferences(t *testing.T) {
	dir := t.TempDir()
	in := filepath.Join(dir, "rules.txt")
	if err := os.WriteFile(in, []byte("block geosite:category-ads-all\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "rules.shrules")

	if code := cmdRulesCompile([]string{"--in", in, "--out", out, "--catalog", dir}); code != 1 {
		t.Fatalf("rules compile without geosite.dat = %d, want 1", code)
	}
	if _, err := os.Stat(out); err == nil {
		t.Fatal("an artifact was written despite the missing catalog")
	}
}

func TestRulesCompileReadsCatalog(t *testing.T) {
	dir := t.TempDir()
	siteData := buildGeositeCatalog(t, "category-ads-all", []string{"ads.example"})
	if err := os.WriteFile(filepath.Join(dir, siteCatalogFile), siteData, 0o600); err != nil {
		t.Fatal(err)
	}
	in := filepath.Join(dir, "rules.txt")
	if err := os.WriteFile(in, []byte("block geosite:category-ads-all\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "rules.shrules")
	if code := cmdRulesCompile([]string{"--in", in, "--out", out, "--catalog", dir}); code != 0 {
		t.Fatalf("rules compile = %d", code)
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	art, err := shrules.ReadArtifact(bytesReader(data))
	if err != nil {
		t.Fatalf("artifact: %v", err)
	}
	if len(art.Rules) == 0 {
		t.Fatal("the compiled artifact is empty")
	}
}

func TestRulesCompileValidatesArguments(t *testing.T) {
	dir := t.TempDir()
	if code := cmdRulesCompile([]string{}); code != 2 {
		t.Fatalf("rules compile without flags = %d, want 2", code)
	}
	if code := cmdRulesCompile([]string{"--in", filepath.Join(dir, "x.txt")}); code != 2 {
		t.Fatalf("rules compile without --out = %d, want 2", code)
	}
	if code := cmdRulesCompile([]string{"--in", "x", "--out", "y", "extra"}); code != 2 {
		t.Fatalf("rules compile with a stray argument = %d, want 2", code)
	}
	empty := filepath.Join(dir, "empty.txt")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if code := cmdRulesCompile([]string{"--in", empty, "--out", filepath.Join(dir, "o.shrules")}); code != 1 {
		t.Fatalf("rules compile of an empty file = %d, want 1", code)
	}
	if code := cmdRulesCompile([]string{"--in", filepath.Join(dir, "missing.txt"), "--out", "o"}); code != 1 {
		t.Fatalf("rules compile of a missing file = %d, want 1", code)
	}
}

func TestRunRulesDispatch(t *testing.T) {
	if code := runRules(nil); code != 2 {
		t.Fatalf("runRules() = %d, want 2", code)
	}
	if code := runRules([]string{"help"}); code != 0 {
		t.Fatalf("runRules(help) = %d", code)
	}
	if code := runRules([]string{"nonsense"}); code != 2 {
		t.Fatalf("runRules(nonsense) = %d, want 2", code)
	}
}

func TestRunFilterWithoutRulesIsEmpty(t *testing.T) {
	filter, err := buildRunFilter(nil)
	if err != nil {
		t.Fatalf("buildRunFilter(nil): %v", err)
	}
	if filter.Active() {
		t.Fatal("an empty --rules set produced an active filter")
	}
	if len(filter.Rules()) != 0 {
		t.Fatalf("filter rules = %d, want 0", len(filter.Rules()))
	}
}

func TestRunFilterLoadsArtifactAndText(t *testing.T) {
	dir := t.TempDir()

	text := filepath.Join(dir, "lan.txt")
	if err := os.WriteFile(text, []byte("bypass 10.0.0.0/8\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	source := filepath.Join(dir, "src.txt")
	if err := os.WriteFile(source, []byte("block domain:ads.example\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	artifact := filepath.Join(dir, "compiled.bin")
	if code := cmdRulesCompile([]string{"--in", source, "--out", artifact, "--catalog", dir}); code != 0 {
		t.Fatalf("rules compile = %d", code)
	}

	filter, err := buildRunFilter([]string{text, artifact})
	if err != nil {
		t.Fatalf("buildRunFilter: %v", err)
	}
	if !filter.Active() {
		t.Fatal("the filter is not active")
	}
	if got := len(filter.Rules()); got != 2 {
		t.Fatalf("filter rules = %d, want 2", got)
	}

	decision := filter.DecideHost("anything.example", mustAddr(t, "10.1.2.3"))
	if decision.Action != shrules.ActionBypass {
		t.Fatalf("LAN decision = %+v, want bypass", decision)
	}
	decision = filter.DecideHost("ads.example", mustAddr(t, "203.0.113.5"))
	if decision.Action != shrules.ActionBlock {
		t.Fatalf("ads decision = %+v, want block", decision)
	}
}

func TestRunFilterRejectsUncompiledReference(t *testing.T) {
	dir := t.TempDir()
	text := filepath.Join(dir, "rules.txt")
	if err := os.WriteFile(text, []byte("block geosite:category-ads-all\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := buildRunFilter([]string{text})
	if err == nil {
		t.Fatal("an uncompiled geosite reference was accepted")
	}
	if !strings.Contains(err.Error(), "rules compile --in") {
		t.Fatalf("error = %v, want the compile hint", err)
	}
}

func TestRunFilterRejectsMissingFile(t *testing.T) {
	_, err := buildRunFilter([]string{filepath.Join(t.TempDir(), "nope.txt")})
	if err == nil {
		t.Fatal("a missing --rules file was accepted")
	}
}

func TestRunRulesFlagIsRepeatable(t *testing.T) {
	var list stringList
	for _, value := range []string{"a.shrules", "b.txt,c.txt"} {
		if err := list.Set(value); err != nil {
			t.Fatalf("Set(%q): %v", value, err)
		}
	}
	if got := strings.Join(list, "|"); got != "a.shrules|b.txt|c.txt" {
		t.Fatalf("list = %q", got)
	}
}
