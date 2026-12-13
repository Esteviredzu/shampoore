package shrules

import (
	"bytes"
	"net/netip"
	"os"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
)

func buildSiteEntry(tag string, domains ...domainFixture) []byte {
	var entry []byte
	entry = protowire.AppendTag(entry, fieldSiteCountry, protowire.BytesType)
	entry = protowire.AppendString(entry, tag)
	for _, d := range domains {
		var body []byte
		body = protowire.AppendTag(body, fieldDomainType, protowire.VarintType)
		body = protowire.AppendVarint(body, uint64(d.kind))
		body = protowire.AppendTag(body, fieldDomainValue, protowire.BytesType)
		body = protowire.AppendString(body, d.value)
		if d.attr != "" {
			body = protowire.AppendTag(body, fieldDomainAttrs, protowire.BytesType)
			body = protowire.AppendString(body, d.attr)
		}
		entry = protowire.AppendTag(entry, fieldSiteDomain, protowire.BytesType)
		entry = protowire.AppendBytes(entry, body)
	}
	return entry
}

type domainFixture struct {
	kind  domainType
	value string
	attr  string
}

func buildIPEntry(tag string, cidrs ...cidrFixture) []byte {
	var entry []byte
	entry = protowire.AppendTag(entry, fieldIPCountry, protowire.BytesType)
	entry = protowire.AppendString(entry, tag)
	for _, c := range cidrs {
		var body []byte
		body = protowire.AppendTag(body, fieldCIDRIP, protowire.BytesType)
		body = protowire.AppendBytes(body, c.addr)
		body = protowire.AppendTag(body, fieldCIDRPrefix, protowire.VarintType)
		body = protowire.AppendVarint(body, uint64(c.bits))
		entry = protowire.AppendTag(entry, fieldIPCIDR, protowire.BytesType)
		entry = protowire.AppendBytes(entry, body)
	}
	return entry
}

type cidrFixture struct {
	addr []byte
	bits int
}

func wrapTop(entries ...[]byte) []byte {
	var out []byte
	for _, entry := range entries {
		out = protowire.AppendTag(out, 1, protowire.BytesType)
		out = protowire.AppendBytes(out, entry)
	}
	return out
}

func TestParseCatalogSite(t *testing.T) {
	data := wrapTop(
		buildSiteEntry("CATEGORY-ADS-ALL",
			domainFixture{kind: domainTypeDomain, value: "ads.example"},
			domainFixture{kind: domainTypeFull, value: "tracker.example.net"},
			domainFixture{kind: domainTypeRegexp, value: `^ad[0-9]+\.`},
			domainFixture{kind: domainTypePlain, value: "Plain.Example"},
		),
		buildSiteEntry("TLD-RU",
			domainFixture{kind: domainTypeDomain, value: "ru"},
		),
	)
	catalog, err := ParseCatalog(bytes.NewReader(data), RefSite)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if catalog.Entries() != 2 {
		t.Fatalf("entries = %d, want 2", catalog.Entries())
	}

	ads := catalog.Selectors("category-ads-all")
	if len(ads) != 4 {
		t.Fatalf("ads selectors = %d, want 4", len(ads))
	}
	byValue := make(map[string]Kind, len(ads))
	for _, sel := range ads {
		byValue[sel.Value] = sel.Kind
	}
	if byValue["ads.example"] != KindDomain {
		t.Errorf("domain selector kind = %v", byValue["ads.example"])
	}
	if byValue["tracker.example.net"] != KindFull {
		t.Errorf("full selector kind = %v", byValue["tracker.example.net"])
	}
	if byValue[`^ad[0-9]+\.`] != KindRegexp {
		t.Errorf("regexp selector kind = %v", byValue[`^ad[0-9]+\.`])
	}

	if byValue["plain.example"] != KindDomain {
		t.Errorf("plain entry kind = %v, want domain", byValue["plain.example"])
	}
}

func TestParseCatalogSkipsAttributedEntries(t *testing.T) {
	data := wrapTop(buildSiteEntry("GOOGLE",
		domainFixture{kind: domainTypeDomain, value: "google.com"},
		domainFixture{kind: domainTypeDomain, value: "ads.google.com", attr: "ads"},
	))
	catalog, err := ParseCatalog(bytes.NewReader(data), RefSite)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	sel := catalog.Selectors("google")
	if len(sel) != 1 || sel[0].Value != "google.com" {
		t.Fatalf("selectors = %+v, want only the plain domain", sel)
	}
	if got := catalog.Attributed("GOOGLE"); got != 1 {
		t.Fatalf("attributed = %d, want 1", got)
	}
}

func TestParseCatalogIP(t *testing.T) {
	data := wrapTop(
		buildIPEntry("RU",
			cidrFixture{addr: []byte{10, 0, 0, 0}, bits: 8},
			cidrFixture{addr: []byte{192, 168, 0, 0}, bits: 16},
		),
		buildIPEntry("PRIVATE",
			cidrFixture{addr: []byte{172, 16, 0, 0}, bits: 12},
		),
	)
	catalog, err := ParseCatalog(bytes.NewReader(data), RefIP)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	sel := catalog.Selectors("ru")
	if len(sel) != 2 {
		t.Fatalf("selectors = %d, want 2", len(sel))
	}
	if sel[0].Kind != KindIP || sel[0].Value != "10.0.0.0/8" {
		t.Errorf("selector = %+v", sel[0])
	}
	if sel[1].Value != "192.168.0.0/16" {
		t.Errorf("selector = %+v", sel[1])
	}
}

func TestParseCatalogFilteredKeepsOnlyRequestedTags(t *testing.T) {
	data := wrapTop(
		buildSiteEntry("KEEP", domainFixture{kind: domainTypeDomain, value: "keep.example"}),
		buildSiteEntry("DROP", domainFixture{kind: domainTypeDomain, value: "drop.example"}),
	)
	catalog, err := ParseCatalogFiltered(bytes.NewReader(data), RefSite, func(tag string) bool {
		return tag == "KEEP"
	})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if catalog.Has("DROP") {
		t.Fatal("filtered catalog kept an unwanted tag")
	}
	if !catalog.Has("keep") {
		t.Fatal("filtered catalog dropped a requested tag")
	}
}

func TestParseCatalogEmptyIsValid(t *testing.T) {
	catalog, err := ParseCatalog(bytes.NewReader(nil), RefSite)
	if err != nil {
		t.Fatalf("empty catalog: %v", err)
	}
	if catalog.Entries() != 0 {
		t.Fatalf("entries = %d, want 0", catalog.Entries())
	}
}

func TestParseCatalogRealFile(t *testing.T) {
	path := os.Getenv("SHAMPOORE_GEOSITE_TEST")
	if path == "" {
		t.Skip("set SHAMPOORE_GEOSITE_TEST to a geosite.dat path to run this test")
	}
	catalog, err := LoadCatalogFile(path)
	if err != nil {
		t.Fatalf("load %s: %v", path, err)
	}
	if catalog.Entries() == 0 {
		t.Fatal("catalog has no entries")
	}

	for _, tag := range catalog.Tags() {
		if len(catalog.Selectors(tag)) > 0 {
			continue
		}
		if catalog.Attributed(tag) == 0 {
			t.Fatalf("category %q resolved to no selectors and skipped nothing", tag)
		}
		t.Logf("category %q is attribute-only (%d skipped)", tag, catalog.Attributed(tag))
	}
	t.Logf("loaded %d categories from %s", catalog.Entries(), path)
}

func TestParseCatalogRealFilePerformance(t *testing.T) {
	path := os.Getenv("SHAMPOORE_GEOSITE_TEST")
	if path == "" {
		t.Skip("set SHAMPOORE_GEOSITE_TEST to a geosite.dat path to run this test")
	}
	catalog, err := LoadCatalogFile(path)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	want := map[string]bool{"CATEGORY-ADS-ALL": true, "TLD-RU": true}
	resolver := &CatalogResolver{Sites: catalog}
	art, err := CompileText("p", "block geosite:category-ads-all\nbypass geosite:tld-ru", ActionProxy, resolver)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	profile, err := ProfileFromArtifact("p", art)
	if err != nil {
		t.Fatal(err)
	}

	if profile.ActionFor("zzzmxvoxooaat.site", netip.Addr{}) != ActionBlock {
		t.Error("catalog domain did not match after compile")
	}
	if profile.ActionFor("example.ru", netip.Addr{}) != ActionBypass {
		t.Error("suffix category did not match after compile")
	}
	_ = want
}

func TestReferencesExtractsDistinctTags(t *testing.T) {
	refs, err := References(`
block geosite:ads
block geosite:ADS
block geoip:ru
bypass domain:example.com
`)
	if err != nil {
		t.Fatalf("references: %v", err)
	}
	if len(refs) != 2 {
		t.Fatalf("refs = %+v, want 2", refs)
	}
}

func TestCompileFromCatalogResolvesReferences(t *testing.T) {
	sites := &Catalog{kind: RefSite, entries: map[string][]Selector{
		"ADS": {{Kind: KindDomain, Value: "ads.example"}},
	}}
	ips := &Catalog{kind: RefIP, entries: map[string][]Selector{
		"RU": {{Kind: KindIP, Value: "10.0.0.0/8"}},
	}}
	resolver := &CatalogResolver{Sites: sites, IPs: ips}
	art, err := CompileText("p", "block geosite:ads\nbypass geoip:ru", ActionProxy, resolver)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if len(art.Rules) != 2 {
		t.Fatalf("rules = %d, want 2", len(art.Rules))
	}
	profile, err := ProfileFromArtifact("p", art)
	if err != nil {
		t.Fatal(err)
	}
	if got := profile.ActionFor("cdn.ads.example", netipAddr("1.2.3.4")); got != ActionBlock {
		t.Errorf("geosite match = %q, want block", got)
	}
	if got := profile.ActionFor("", netipAddr("10.9.9.9")); got != ActionBypass {
		t.Errorf("geoip match = %q, want bypass", got)
	}
}

func netipAddr(s string) netip.Addr { return netip.MustParseAddr(s) }
