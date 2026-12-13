package geofilter

import (
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/shrules"
)

func writeFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestUnifiedProfileParsesEverySelectorKind(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "mixed.rules", `
# ads
block domain:ads.example
block full:tracker.example.net
block keyword:pixel
block regexp:^stat[0-9]+\.
bypass .ru
block 10.0.0.0/8
bypass 192.168.1.0/24
`)
	writeFile(t, dir, "rules.state.json", `{"mixed": true}`)

	f := NewFilter(ActionProxy)
	if err := f.LoadDir(dir); err != nil {
		t.Fatalf("load: %v", err)
	}
	rules := f.Rules()
	if len(rules) != 1 {
		t.Fatalf("profiles = %d, want 1", len(rules))
	}
	if len(rules[0].Lines) != 7 {
		t.Fatalf("lines = %d, want 7", len(rules[0].Lines))
	}
	if len(rules[0].CIDRs) != 2 {
		t.Fatalf("cidrs = %v, want 2", rules[0].CIDRs)
	}
	if !f.Active() || !f.HasDomainRules() {
		t.Fatalf("active=%v hasDomain=%v", f.Active(), f.HasDomainRules())
	}

	cases := []struct {
		host string
		ip   string
		want Action
	}{
		{"x.ads.example", "", ActionBlock},
		{"tracker.example.net", "", ActionBlock},
		{"tracker.example.net.evil.org", "", ActionProxy},
		{"cdn.pixel.io", "", ActionBlock},
		{"stat42.example", "", ActionBlock},
		{"example.ru", "", ActionBypass},
		{"", "10.1.2.3", ActionBlock},
		{"", "192.168.1.7", ActionBypass},
		{"", "8.8.8.8", ActionProxy},
	}
	for _, tc := range cases {
		q := Query{Host: tc.host}
		if tc.ip != "" {
			q.Addr = netip.MustParseAddr(tc.ip)
		}
		if got := f.Decide(q).Action; got != tc.want {
			t.Errorf("Decide(%q,%q) = %q, want %q", tc.host, tc.ip, got, tc.want)
		}
	}
}

func TestProfileOrderDecidesAcrossProfiles(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "10-first.rules", "block domain:shared.example\n")
	writeFile(t, dir, "20-second.rules", "bypass domain:shared.example\n")
	writeFile(t, dir, "rules.state.json", `{"10-first": true, "20-second": true}`)

	f := NewFilter(ActionProxy)
	if err := f.LoadDir(dir); err != nil {
		t.Fatal(err)
	}
	d := f.Decide(Query{Host: "shared.example"})
	if d.Action != ActionBlock || d.Profile != "10-first" {
		t.Fatalf("decision = %+v, want block from 10-first", d)
	}
}

func TestDisabledProfileDoesNotMatchOrCompile(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "off.rules", "block domain:example.com\n")
	writeFile(t, dir, "rules.state.json", `{"off": false}`)

	f := NewFilter(ActionProxy)
	if err := f.LoadDir(dir); err != nil {
		t.Fatal(err)
	}
	if f.Active() {
		t.Fatal("disabled profile reported as active")
	}
	if got := f.Decide(Query{Host: "example.com"}).Action; got != ActionProxy {
		t.Fatalf("disabled profile matched: %q", got)
	}
}

func TestLegacyCIDRFileStillLoads(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "ru.txt", "# country\n5.5.0.0/16\n2.56.24.0/22\n")
	writeFile(t, dir, "rules.state.json", `{"ru": true}`)

	f := NewFilter(ActionBypass)
	if err := f.LoadDir(dir); err != nil {
		t.Fatal(err)
	}
	if got := f.Decide(Query{Addr: netip.MustParseAddr("5.5.1.1")}).Action; got != ActionBypass {
		t.Fatalf("legacy cidr did not match: %q", got)
	}
	if !f.Active() {
		t.Fatal("legacy profile reported inactive")
	}
	if f.HasDomainRules() {
		t.Fatal("legacy profile must not report domain rules")
	}
}

func TestLegacyJSONFileStillLoads(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "lan.json", `{"cidrs":["10.0.0.0/8","8.8.8.8"]}`)
	writeFile(t, dir, "rules.state.json", `{"lan": true}`)

	f := NewFilter(ActionBypass)
	if err := f.LoadDir(dir); err != nil {
		t.Fatal(err)
	}
	if got := f.Decide(Query{Addr: netip.MustParseAddr("10.1.1.1")}).Action; got != ActionBypass {
		t.Fatalf("json cidr did not match: %q", got)
	}

	if got := f.Decide(Query{Addr: netip.MustParseAddr("8.8.8.8")}).Action; got != ActionBypass {
		t.Fatalf("bare json address did not match: %q", got)
	}

	neighbour := f.Decide(Query{Addr: netip.MustParseAddr("8.8.4.4"), Default: ActionProxy})
	if neighbour.Matched || neighbour.Action != ActionProxy {
		t.Fatalf("neighbour of a bare address matched: %+v", neighbour)
	}
}

func TestCompiledArtifactLoadsDirectly(t *testing.T) {
	dir := t.TempDir()
	art, err := shrules.CompileText("art", "block domain:ads.example\nbypass 10.0.0.0/8", ActionProxy, nil)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytesBuffer
	if err := shrules.WriteArtifact(&buf, art.DefaultAction, art.Rules); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "art.shrules"), buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	writeFile(t, dir, "rules.state.json", `{"art": true}`)

	f := NewFilter(ActionProxy)
	if err := f.LoadDir(dir); err != nil {
		t.Fatalf("load artifact: %v", err)
	}
	if got := f.Decide(Query{Host: "x.ads.example"}).Action; got != ActionBlock {
		t.Fatalf("artifact domain rule = %q", got)
	}
	if got := f.Decide(Query{Addr: netip.MustParseAddr("10.9.9.9")}).Action; got != ActionBypass {
		t.Fatalf("artifact ip rule = %q", got)
	}
}

func TestSetEnabledCompilesOnDemand(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "p.rules", "block domain:example.com\n")
	writeFile(t, dir, "rules.state.json", `{"p": false}`)

	f := NewFilter(ActionProxy)
	if err := f.LoadDir(dir); err != nil {
		t.Fatal(err)
	}
	if f.Active() {
		t.Fatal("profile must start disabled")
	}
	if err := f.SetEnabled("p", true); err != nil {
		t.Fatalf("enable: %v", err)
	}
	if got := f.Decide(Query{Host: "example.com"}).Action; got != ActionBlock {
		t.Fatalf("enabled profile did not match: %q", got)
	}
	if !f.Active() {
		t.Fatal("enabled profile reported inactive")
	}
	if err := f.SetEnabled("p", false); err != nil {
		t.Fatal(err)
	}
	if f.Active() {
		t.Fatal("disabled profile reported active")
	}
}

func TestQueryDefaultOverridesFilterAction(t *testing.T) {
	f := NewFilter(ActionBlock)
	if got := f.Decide(Query{Host: "example.com", Default: ActionBypass}).Action; got != ActionBypass {
		t.Fatalf("query default = %q, want bypass", got)
	}
	if got := f.Decide(Query{Host: "example.com"}).Action; got != ActionBlock {
		t.Fatalf("filter default = %q, want block", got)
	}
}

func TestHostWinsOverAddress(t *testing.T) {
	f := NewFilter(ActionProxy)
	if err := f.LoadDir(writeProfiles(t, map[string]string{
		"p.rules": "block domain:blocked.example\nbypass 10.0.0.0/8\n",
	})); err != nil {
		t.Fatal(err)
	}

	d := f.Decide(Query{Host: "blocked.example", Addr: netip.MustParseAddr("10.1.1.1")})
	if d.Action != ActionBlock {
		t.Fatalf("host rule lost to address rule: %+v", d)
	}
}

func writeProfiles(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	state := map[string]string{}
	for name, content := range files {
		writeFile(t, dir, name, content)
	}
	for name := range files {
		state[trimExt(name)] = "true"
	}
	payload := "{"
	first := true
	for name := range state {
		if !first {
			payload += ","
		}
		first = false
		payload += `"` + name + `": true`
	}
	payload += "}"
	writeFile(t, dir, "rules.state.json", payload)
	return dir
}

func trimExt(name string) string {
	for i := len(name) - 1; i >= 0; i-- {
		if name[i] == '.' {
			return name[:i]
		}
	}
	return name
}

func TestLoadDirReportsParseErrors(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "bad.rules", "block geosite:x@ads\n")
	writeFile(t, dir, "rules.state.json", `{"bad": true}`)

	f := NewFilter(ActionProxy)
	err := f.LoadDir(dir)
	if err == nil {
		t.Fatal("invalid rule text must be reported")
	}
}

type bytesBuffer struct{ buf []byte }

func (b *bytesBuffer) Write(p []byte) (int, error) {
	b.buf = append(b.buf, p...)
	return len(p), nil
}

func (b *bytesBuffer) Bytes() []byte { return b.buf }

func TestTextAndArtifactShareOneProfile(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "p.txt", "block domain:from-text.example\n")
	art, err := shrules.CompileText("p", "block domain:from-artifact.example", ActionProxy, nil)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytesBuffer
	if err := shrules.WriteArtifact(&buf, art.DefaultAction, art.Rules); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "p.shrules"), buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	writeFile(t, dir, "rules.state.json", `{"p": true}`)

	f := NewFilter(ActionProxy)
	if err := f.LoadDir(dir); err != nil {
		t.Fatalf("load: %v", err)
	}
	if got := len(f.Rules()); got != 1 {
		t.Fatalf("profiles = %d, want 1", got)
	}
	rule := f.Rules()[0]
	if len(rule.Lines) == 0 {
		t.Fatal("the editable text must stay available for the panel")
	}
	if got := f.Decide(Query{Host: "from-artifact.example"}).Action; got != ActionBlock {
		t.Fatalf("artifact rule did not apply: %q", got)
	}

	if got := f.Decide(Query{Host: "from-text.example"}).Action; got != ActionProxy {
		t.Fatalf("text overrode the artifact: %q", got)
	}
}

func TestCatalogTextProfileUsesArtifact(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "ads.txt", "block geosite:category-ads-all\n")

	art, err := shrules.CompileText("ads", "block domain:ads.example", ActionProxy, nil)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytesBuffer
	if err := shrules.WriteArtifact(&buf, art.DefaultAction, art.Rules); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ads.shrules"), buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	writeFile(t, dir, "rules.state.json", `{"ads": true}`)

	f := NewFilter(ActionProxy)
	if err := f.LoadDir(dir); err != nil {
		t.Fatalf("load with catalog text: %v", err)
	}
	if got := f.Decide(Query{Host: "ads.example"}).Action; got != ActionBlock {
		t.Fatalf("compiled artifact was not used: %q", got)
	}

	if err := f.SetEnabled("ads", false); err != nil {
		t.Fatalf("disable: %v", err)
	}
	if err := f.SetEnabled("ads", true); err != nil {
		t.Fatalf("enable must not require the catalog: %v", err)
	}
	if got := f.Decide(Query{Host: "ads.example"}).Action; got != ActionBlock {
		t.Fatalf("re-enabled artifact did not apply: %q", got)
	}
}

func TestCatalogTextWithoutArtifactFails(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, "ads.txt", "block geosite:category-ads-all\n")
	writeFile(t, dir, "rules.state.json", `{"ads": true}`)

	f := NewFilter(ActionProxy)
	err := f.LoadDir(dir)
	if err == nil {
		t.Fatal("a catalog reference without an artifact was accepted")
	}
	if strings.Contains(err.Error(), `profile ""`) {
		t.Fatalf("error must name the profile, got %q", err)
	}
}
