package shrules

import (
	"bytes"
	"net/netip"
	"strings"
	"testing"
)

func mustProfile(t *testing.T, text string, def Action) *Profile {
	t.Helper()
	rules, err := Parse(text)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	p, err := NewProfile("test", rules, def, nil)
	if err != nil {
		t.Fatalf("profile: %v", err)
	}
	return p
}

func TestFirstMatchOrderAcrossSelectorKinds(t *testing.T) {

	p := mustProfile(t, `
bypass domain:example.com
block  domain:ads.example.com
block  10.0.0.0/8
bypass 10.1.0.0/16
`, ActionProxy)

	cases := []struct {
		host string
		ip   string
		want Action
	}{
		{"ads.example.com", "", ActionBypass},
		{"www.example.com", "", ActionBypass},
		{"ads.example.com", "10.1.2.3", ActionBypass},
		{"", "10.5.5.5", ActionBlock},
		{"", "10.1.2.3", ActionBlock},
		{"other.org", "", ActionProxy},
	}
	for _, tc := range cases {
		var addr netip.Addr
		if tc.ip != "" {
			addr = netip.MustParseAddr(tc.ip)
		}
		if got := p.ActionFor(tc.host, addr); got != tc.want {
			t.Errorf("ActionFor(%q, %q) = %q, want %q", tc.host, tc.ip, got, tc.want)
		}
	}
}

func TestSuffixTrieMatchesSubdomainsOnly(t *testing.T) {
	p := mustProfile(t, "block domain:example.com\n", ActionProxy)
	for _, host := range []string{"example.com", "a.example.com", "x.y.example.com"} {
		if got := p.ActionFor(host, netip.Addr{}); got != ActionBlock {
			t.Errorf("%q should be blocked, got %q", host, got)
		}
	}
	for _, host := range []string{"notexample.com", "example.com.evil.net", "example.org"} {
		if got := p.ActionFor(host, netip.Addr{}); got != ActionProxy {
			t.Errorf("%q should not be blocked, got %q", host, got)
		}
	}
}

func TestFullSelectorIsExact(t *testing.T) {
	p := mustProfile(t, "block full:example.com\n", ActionProxy)
	if got := p.ActionFor("example.com", netip.Addr{}); got != ActionBlock {
		t.Fatalf("exact host must match, got %q", got)
	}
	if got := p.ActionFor("a.example.com", netip.Addr{}); got != ActionProxy {
		t.Fatalf("subdomain must not match a full: rule, got %q", got)
	}
}

func TestKeywordAndRegexp(t *testing.T) {
	p := mustProfile(t, "block keyword:tracker\nblock regexp:^ad[0-9]+\\.\n", ActionProxy)
	if got := p.ActionFor("cdn.tracker.io", netip.Addr{}); got != ActionBlock {
		t.Errorf("keyword did not match: %q", got)
	}
	if got := p.ActionFor("ad42.example", netip.Addr{}); got != ActionBlock {
		t.Errorf("regexp did not match: %q", got)
	}
	if got := p.ActionFor("bad42.example", netip.Addr{}); got != ActionProxy {
		t.Errorf("regexp matched too much: %q", got)
	}
}

func TestPunycodeSuffixAndBareDomain(t *testing.T) {
	p := mustProfile(t, "block .рф\nbypass .RU\n", ActionProxy)
	if got := p.ActionFor("пример.рф", netip.Addr{}); got != ActionBlock {
		t.Errorf("IDN suffix did not match: %q", got)
	}
	if got := p.ActionFor("example.ru", netip.Addr{}); got != ActionBypass {
		t.Errorf("domain was not bypassed: %q", got)
	}
}

func TestBareSuffixWithLeadingDotIsDomain(t *testing.T) {
	p := mustProfile(t, "bypass .ru\n", ActionProxy)
	if got := p.ActionFor("yandex.ru", netip.Addr{}); got != ActionBypass {
		t.Errorf("suffix did not match: %q", got)
	}
	if got := p.ActionFor("notru", netip.Addr{}); got != ActionProxy {
		t.Errorf("unrelated host changed: %q", got)
	}
	if got := p.ActionFor("ru", netip.Addr{}); got != ActionBypass {
		t.Errorf("apex should match its own domain rule: %q", got)
	}
}

func TestIPPrefixAndBareAddress(t *testing.T) {
	p := mustProfile(t, `
block 192.168.0.0/16
block 2001:db8::/32
block 8.8.8.8
`, ActionProxy)

	if got := p.ActionFor("", netip.MustParseAddr("192.168.5.5")); got != ActionBlock {
		t.Errorf("cidr missed: %q", got)
	}
	if got := p.ActionFor("", netip.MustParseAddr("2001:db8::1")); got != ActionBlock {
		t.Errorf("ipv6 cidr missed: %q", got)
	}
	if got := p.ActionFor("", netip.MustParseAddr("8.8.8.8")); got != ActionBlock {
		t.Errorf("bare address missed: %q", got)
	}
	if got := p.ActionFor("", netip.MustParseAddr("8.8.4.4")); got != ActionProxy {
		t.Errorf("neighbour address matched: %q", got)
	}
}

func TestDefaultActionFollowsRole(t *testing.T) {
	if DefaultActionForRole("client") != ActionProxy {
		t.Fatal("client default must keep traffic in the tunnel")
	}
	if DefaultActionForRole("server") != ActionBypass {
		t.Fatal("exit default must allow traffic")
	}
	p := mustProfile(t, "domain:example.com\n", ActionBypass)
	if got := p.ActionFor("example.com", netip.Addr{}); got != ActionBypass {
		t.Fatalf("prefixed-less rule must inherit the profile action, got %q", got)
	}
	if got := p.ActionFor("other.com", netip.Addr{}); got != ActionBypass {
		t.Fatalf("unmatched rule must fall back to the profile action, got %q", got)
	}
}

func TestParseRejectsUnsupportedSyntax(t *testing.T) {
	cases := []string{
		"block geosite:google@ads",
		"domain:example.com@ads",
		"block ",
		"regexp:[",
		"block not an address",
		"block",
		"10.0.0.0/33",
	}
	for _, text := range cases {
		if _, err := Parse(text); err == nil {
			t.Errorf("%q should be rejected", text)
		}
	}
}

func TestParseAcceptsCommentsAndBlankLines(t *testing.T) {
	rules, err := Parse(`
# comment
// another

block domain:example.com   # trailing comment
; semicolon
`)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(rules) != 1 {
		t.Fatalf("got %d rules, want 1", len(rules))
	}
	if rules[0].Line != 5 {
		t.Fatalf("line number = %d, want 5", rules[0].Line)
	}
}

func TestArtifactRoundTripPreservesOrder(t *testing.T) {
	text := strings.Join([]string{
		"bypass domain:example.com",
		"block full:ads.example.com",
		"block keyword:track",
		"block regexp:^ad\\.",
		"block 10.0.0.0/8",
		"proxy .ru",
	}, "\n")
	art, err := CompileText("p", text, ActionProxy, nil)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if len(art.Rules) != 6 {
		t.Fatalf("got %d rules, want 6", len(art.Rules))
	}

	var buf bytes.Buffer
	if err := WriteArtifact(&buf, art.DefaultAction, art.Rules); err != nil {
		t.Fatalf("write: %v", err)
	}
	read, err := ReadArtifact(&buf)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if read.DefaultAction != art.DefaultAction {
		t.Fatalf("default action = %q, want %q", read.DefaultAction, art.DefaultAction)
	}
	if len(read.Rules) != len(art.Rules) {
		t.Fatalf("got %d rules, want %d", len(read.Rules), len(art.Rules))
	}
	for i := range art.Rules {
		if read.Rules[i].Action != art.Rules[i].Action ||
			read.Rules[i].Selector != art.Rules[i].Selector {
			t.Fatalf("rule %d = %+v, want %+v", i, read.Rules[i], art.Rules[i])
		}
	}

	orig := mustProfile(t, text, ActionProxy)
	restored, err := ProfileFromArtifact("p", read)
	if err != nil {
		t.Fatalf("profile from artifact: %v", err)
	}
	for _, host := range []string{"example.com", "ads.example.com", "track.io", "ad1.net", "site.ru", "x.org"} {
		if got, want := restored.ActionFor(host, netip.Addr{}), orig.ActionFor(host, netip.Addr{}); got != want {
			t.Errorf("%q: restored=%q original=%q", host, got, want)
		}
	}
}

func TestArtifactRejectsTruncatedInput(t *testing.T) {
	art := &Artifact{DefaultAction: ActionProxy, Rules: []Rule{
		{Action: ActionBlock, Selector: Selector{Kind: KindDomain, Value: "example.com"}},
	}}
	var buf bytes.Buffer
	if err := WriteArtifact(&buf, art.DefaultAction, art.Rules); err != nil {
		t.Fatal(err)
	}
	full := buf.Bytes()
	for _, size := range []int{0, 3, 6, 9, len(full) - 1} {
		if _, err := ReadArtifact(bytes.NewReader(full[:size])); err == nil {
			t.Errorf("truncated artifact of %d bytes was accepted", size)
		}
	}
}

func TestArtifactRejectsUnresolvedReference(t *testing.T) {
	rules, err := Parse("block geosite:category-ads-all")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := WriteArtifact(&buf, ActionProxy, rules); err == nil {
		t.Fatal("artifact with an unresolved reference must not be written")
	}
}

func TestCompileTextRequiresCatalogForReferences(t *testing.T) {
	if _, err := CompileText("p", "block geosite:anything", ActionProxy, nil); err == nil {
		t.Fatal("compile without a resolver must fail")
	}
}

func TestCatalogResolverReturnsSelectors(t *testing.T) {
	sites := &Catalog{kind: RefSite, entries: map[string][]Selector{
		"ADS": {{Kind: KindDomain, Value: "ads.example"}},
	}}
	res := &CatalogResolver{Sites: sites}
	got, err := res.Resolve(Ref{Kind: RefSite, Tag: "ads"})
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if len(got) != 1 || got[0].Value != "ads.example" {
		t.Fatalf("selectors = %+v", got)
	}
	if _, err := res.Resolve(Ref{Kind: RefIP, Tag: "anything"}); err == nil {
		t.Fatal("missing geoip catalog must fail")
	}
}

func TestArtifactSizeStaysSmall(t *testing.T) {

	var sb strings.Builder
	raw := 0
	for i := 0; i < 20000; i++ {
		line := "block domain:host" + itoa(i) + ".example.com\n"
		sb.WriteString(line)
		raw += len(line)
	}
	art, err := CompileText("p", sb.String(), ActionProxy, nil)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	var buf bytes.Buffer
	if err := WriteArtifact(&buf, art.DefaultAction, art.Rules); err != nil {
		t.Fatal(err)
	}
	if buf.Len() >= raw {
		t.Fatalf("artifact %d bytes is not smaller than text %d bytes", buf.Len(), raw)
	}
	t.Logf("text %d bytes -> artifact %d bytes", raw, buf.Len())
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	var digits [20]byte
	i := len(digits)
	for v > 0 {
		i--
		digits[i] = byte('0' + v%10)
		v /= 10
	}
	return string(digits[i:])
}

func TestRuleWithEmptyActionInheritsProfileDefault(t *testing.T) {
	rules, err := Parse("domain:example.com")
	if err != nil {
		t.Fatal(err)
	}
	if rules[0].Action != "" {
		t.Fatalf("action = %q, want empty", rules[0].Action)
	}
	for _, def := range []Action{ActionBypass, ActionBlock, ActionProxy} {
		p, err := NewProfile("p", rules, def, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := p.ActionFor("example.com", netip.Addr{}); got != def {
			t.Errorf("default %q: got %q", def, got)
		}
	}
}

func TestActiveAndHasDomainRules(t *testing.T) {
	empty := mustProfile(t, "# nothing\n", ActionProxy)
	if empty.Active() {
		t.Error("empty profile must report inactive")
	}
	if empty.HasDomainRules() {
		t.Error("empty profile must not report domain rules")
	}
	ipOnly := mustProfile(t, "block 10.0.0.0/8", ActionProxy)
	if !ipOnly.Active() {
		t.Error("ip profile must be active")
	}
	if ipOnly.HasDomainRules() {
		t.Error("ip-only profile must not report domain rules")
	}
	withDomain := mustProfile(t, "block domain:example.com", ActionProxy)
	if !withDomain.HasDomainRules() {
		t.Error("domain rule was not detected")
	}
}
