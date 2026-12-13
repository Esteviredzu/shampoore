package shrules

import (
	"strings"
	"testing"
)

func TestCatalogSelectorTextRoundTrips(t *testing.T) {
	catalog := &Catalog{kind: RefSite, entries: map[string][]Selector{
		"T": {
			{Kind: KindDomain, Value: "example.com"},
			{Kind: KindFull, Value: "exact.example.com"},
			{Kind: KindRegexp, Value: `^ad[0-9]+\.`},
		},
	}}
	for _, sel := range catalog.Selectors("t") {
		rules, err := Parse("block " + sel.Text())
		if err != nil {
			t.Fatalf("selector %q does not parse: %v", sel.Text(), err)
		}
		if rules[0].Selector != sel {
			t.Fatalf("round trip changed %+v into %+v", sel, rules[0].Selector)
		}
	}
}

func TestIPSelectorTextRoundTrips(t *testing.T) {
	for _, text := range []string{"10.0.0.0/8", "192.168.1.0/24", "2001:db8::/32", "8.8.8.8/32"} {
		rules, err := Parse("block " + text)
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		if rules[0].Selector.Text() != text {
			t.Fatalf("%s normalized to %s", text, rules[0].Selector.Text())
		}
	}
}

func TestParseErrorMentionsLine(t *testing.T) {
	_, err := Parse("block domain:ok.example\n\nblock regexp:[\n")
	if err == nil {
		t.Fatal("expected an error")
	}
	if !strings.Contains(err.Error(), "line 3") {
		t.Fatalf("error %q does not mention line 3", err)
	}
}
