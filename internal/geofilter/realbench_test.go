package geofilter

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/shrules"
)

func TestRealCompileSize(t *testing.T) {
	gs := os.Getenv("SHAMPOORE_GEOSITE_TEST")
	gi := os.Getenv("SHAMPOORE_GEOIP_TEST")
	if gs == "" || gi == "" {
		t.Skip()
	}
	sites, err := shrules.LoadCatalogFile(gs)
	if err != nil {
		t.Fatal(err)
	}
	ips, err := shrules.LoadCatalogFile(gi)
	if err != nil {
		t.Fatal(err)
	}
	res := &shrules.CatalogResolver{Sites: sites, IPs: ips}
	text := "block geosite:category-ads-all\nbypass geosite:tld-ru\nbypass geosite:category-media-ru\nbypass geoip:ru\nblock geoip:private\n"
	art, err := shrules.CompileText("p", text, shrules.ActionProxy, res)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "p.shrules")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := shrules.WriteArtifact(f, art.DefaultAction, art.Rules); err != nil {
		t.Fatal(err)
	}
	f.Close()
	st, _ := os.Stat(path)
	t.Logf("rules=%d artifact=%.2f MiB", len(art.Rules), float64(st.Size())/1048576)

	flt := NewFilter(shrules.ActionProxy)
	os.WriteFile(filepath.Join(dir, "rules.state.json"), []byte(`{"p": true}`), 0o644)
	start := testing.Benchmark(func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := flt.LoadDir(dir); err != nil {
				t.Fatal(err)
			}
		}
	})
	t.Logf("LoadDir: %v/op", start.T/time.Duration(1))
}
