package shrules

import (
	"bytes"
	"net/netip"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
)

func TestRequiredTagsSplitsCatalogs(t *testing.T) {
	sites, ips, err := RequiredTags("block geosite:ads\nbypass geoip:ru\nblock geosite:ADS\n")
	if err != nil {
		t.Fatalf("required tags: %v", err)
	}
	if len(sites) != 1 || sites[0] != "ADS" {
		t.Fatalf("site tags = %v", sites)
	}
	if len(ips) != 1 || ips[0] != "RU" {
		t.Fatalf("ip tags = %v", ips)
	}
}

func TestUsesCatalog(t *testing.T) {
	if UsesCatalog("block domain:example.com") {
		t.Fatal("plain text reported a catalog dependency")
	}
	if !UsesCatalog("block geosite:ads") {
		t.Fatal("reference was not detected")
	}
}

func TestCompileWithoutCatalogFails(t *testing.T) {
	_, err := Compile(CompileOptions{Name: "p", Text: "block geosite:ads", DefaultAction: ActionProxy})
	if err == nil {
		t.Fatal("missing geosite.dat was not reported")
	}
}

func TestCompileTextOnlyProfile(t *testing.T) {
	res, err := Compile(CompileOptions{
		Name:          "p",
		Text:          "block domain:ads.example\nbypass 10.0.0.0/8",
		DefaultAction: ActionProxy,
	})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if res.Rules != 2 || len(res.Bytes) == 0 {
		t.Fatalf("result = %+v", res)
	}
	if uses := UsesCatalog("block domain:x"); uses {
		t.Fatal("text profile must not need catalogs")
	}
}

func TestPruneAndCompileShrinksCatalog(t *testing.T) {
	siteData := wrapTop(
		buildSiteEntry("ADS", domainFixture{kind: domainTypeDomain, value: "ads.example"}),
		buildSiteEntry("OTHER", domainFixture{kind: domainTypeDomain, value: "other.example"}),
		buildSiteEntry("MORE", domainFixture{kind: domainTypeDomain, value: "more.example"}),
	)
	res, err := PruneAndCompile(CompileOptions{
		Name:          "p",
		Text:          "block geosite:ads",
		DefaultAction: ActionProxy,
	}, siteData, nil)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	profile, err := ProfileFromArtifact("p", res.Artifact)
	if err != nil {
		t.Fatal(err)
	}
	if profile.ActionFor("ads.example", netip.Addr{}) != ActionBlock {
		t.Fatal("pruned category did not match")
	}
	if profile.ActionFor("other.example", netip.Addr{}) != ActionProxy {
		t.Fatal("unreferenced category leaked into the artifact")
	}
}

func TestPruneAndCompileReportsMissingCatalog(t *testing.T) {
	if _, err := PruneAndCompile(CompileOptions{
		Name: "p", Text: "block geoip:ru", DefaultAction: ActionProxy,
	}, nil, nil); err == nil {
		t.Fatal("missing geoip.dat was not reported")
	}
}

func TestCompileARTIFACTLoadsAsProfile(t *testing.T) {
	res, err := Compile(CompileOptions{Name: "p", Text: "block full:exact.example", DefaultAction: ActionBlock})
	if err != nil {
		t.Fatal(err)
	}
	art, err := ReadArtifact(bytes.NewReader(res.Bytes))
	if err != nil {
		t.Fatalf("read artifact: %v", err)
	}
	if art.DefaultAction != ActionBlock {
		t.Fatalf("default action = %q", art.DefaultAction)
	}
	if len(art.Rules) != 1 || art.Rules[0].Selector.Value != "exact.example" {
		t.Fatalf("rules = %+v", art.Rules)
	}
}

func TestPruneCatalogKeepsOnlyRequested(t *testing.T) {
	data := wrapTop(
		buildSiteEntry("KEEP", domainFixture{kind: domainTypeDomain, value: "keep.example"}),
		buildSiteEntry("DROP", domainFixture{kind: domainTypeDomain, value: "drop.example"}),
	)
	catalog, err := PruneCatalog(bytes.NewReader(data), RefSite, []string{"keep"})
	if err != nil {
		t.Fatalf("prune: %v", err)
	}
	if catalog.Has("DROP") {
		t.Fatal("unrequested tag survived pruning")
	}
	if !catalog.Has("KEEP") {
		t.Fatal("requested tag was dropped")
	}
}

var _ = protowire.AppendTag
