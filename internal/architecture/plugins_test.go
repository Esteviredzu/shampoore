package architecture

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/capability"
	"github.com/Esteviredzu/shampoore/internal/transport"

	_ "github.com/Esteviredzu/shampoore/internal/transport/all"
	_ "github.com/Esteviredzu/shampoore/internal/transport/all/relay"

	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/mimic"
)

func TestRelaySidecarsAreDeclaredByTransportPackage(t *testing.T) {
	sidecars := app.AllRelaySidecars()
	if len(sidecars) == 0 {
		t.Fatal("no relay sidecars are registered")
	}
	seen := map[string]struct{}{}
	for _, sidecar := range sidecars {
		if sidecar.Name == "" {
			t.Errorf("sidecar has an empty name: %+v", sidecar)
		}
		if _, dup := seen[sidecar.Name]; dup {
			t.Errorf("sidecar %q is registered twice", sidecar.Name)
		}
		seen[sidecar.Name] = struct{}{}
		if len(sidecar.Options) == 0 {
			t.Errorf("sidecar %q declares no options", sidecar.Name)
		}
		if sidecar.Enabled == nil || sidecar.Start == nil {
			t.Errorf("sidecar %q must define Enabled and Start", sidecar.Name)
		}
	}
}

func TestRelayAssetHTTPGuardIsGeneric(t *testing.T) {
	assetType := capability.RelayAsset{}
	if assetType.HTTP != nil {
		t.Fatal("zero RelayAsset must not carry an HTTP guard")
	}
	if assetType.StripProxyHeaders {
		t.Fatal("zero RelayAsset must not strip proxy headers")
	}
	d, ok := app.DescriptorFor("silo")
	if !ok {
		t.Fatal("silo descriptor is missing")
	}
	if d.Caps.Relay == nil {
		t.Fatal("silo must expose Relay capabilities")
	}
	asset, err := d.Caps.Relay.RelayAsset(capability.RelayContext{
		Domain: "s3.example.com",
		Secrets: map[string]string{
			"minio_root_user":     "minio-test",
			"minio_root_password": "secret",
			"s3_bucket":           "bucket",
		},
	})
	if err != nil {
		t.Fatalf("relay asset: %v", err)
	}
	if asset.HTTP == nil {
		t.Fatal("silo relay asset must declare an HTTP guard")
	}
	if asset.HTTP.AuthHeader != "Authorization" {
		t.Errorf("auth header = %q", asset.HTTP.AuthHeader)
	}
	if asset.HTTP.ETag == "" {
		t.Error("http guard must set an ETag")
	}
}

func TestSWSRelayStripsTheProxyBanner(t *testing.T) {
	d, ok := app.DescriptorFor("sws")
	if !ok || d.Caps.Relay == nil {
		t.Fatal("sws must expose Relay capabilities")
	}
	asset, err := d.Caps.Relay.RelayAsset(capability.RelayContext{
		ServiceName: "relay-test",
		Secrets:     map[string]string{"sws_password": "secret"},
	})
	if err != nil {
		t.Fatalf("relay asset: %v", err)
	}
	if !asset.StripProxyHeaders {
		t.Fatal("sws relay asset must strip the reverse-proxy banner")
	}
	if asset.Upstream == "" {
		t.Fatal("sws relay asset has no upstream")
	}
	if asset.HTTP != nil {
		t.Fatalf("sws must not install an HTTP guard: %+v", asset.HTTP)
	}
}

func TestNoDecoyWebsiteAssetsAreEmbedded(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	walkErr := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			if path == root {
				return nil
			}
			switch info.Name() {
			case ".git", "bin", "dist", "vendor", "example_website", "node_modules":
				return filepath.SkipDir
			}
			return nil
		}
		if strings.ToLower(filepath.Ext(path)) != ".go" {
			return nil
		}
		if strings.HasSuffix(path, "_test.go") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(data, []byte("example_website")) {
			rel, _ := filepath.Rel(root, path)
			t.Errorf("%s references example_website; the decoy site is a reference only", rel)
		}
		return nil
	})
	if walkErr != nil {
		t.Fatal(walkErr)
	}
}

func TestMimicHostIsSharedByMirrorTransports(t *testing.T) {
	d, ok := app.DescriptorFor("jellyfin")
	if !ok {
		t.Fatal("jellyfin descriptor is missing")
	}
	if d.Engine != "shttps" {
		t.Fatalf("jellyfin engine = %q, want shttps", d.Engine)
	}

	if _, ok := app.DescriptorFor("mimic"); ok {
		t.Fatal("the mimic host must not be a routable descriptor")
	}

	var secretField, namespacedField bool
	for _, f := range d.Fields {
		switch f.Key {
		case "secret":
			secretField = true
		case "jellyfin_secret":
			namespacedField = true
		}
	}
	if !secretField {
		t.Error("jellyfin must keep rendering the secret as \"secret\"")
	}
	if namespacedField {
		t.Error("jellyfin_secret must stay a storage key, not a transport field")
	}
	specs := d.Caps.Secrets.SecretSpecs()
	if len(specs) != 1 || specs[0].Key != "jellyfin_secret" {
		t.Fatalf("secret specs = %+v", specs)
	}
	aliases := specs[0].Aliases
	found := false
	for _, alias := range aliases {
		if alias == "secret" {
			found = true
		}
	}
	if !found {
		t.Fatalf("secret aliases = %v, want the transport field \"secret\"", aliases)
	}
}

func TestMimicIsNotImportedByTheCompositionRoot(t *testing.T) {
	root, err := filepath.Abs("../transport/all/all.go")
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(root)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "engine/shttps/mimic") {
		t.Fatal("the composition root must import profiles, never the mimic host")
	}
}

func TestTelemetryLayersCarryTheirEngine(t *testing.T) {
	want := map[string]string{
		"sws":                 "sws",
		"jellyfin":            "shttps",
		"silo":                "sobj",
		"vks3":                "sobj",
		"livekit_datachannel": "rtc",
		"yandex":              "board",
		"yandex_telemost_raw": "meet",
	}
	for kind, engine := range want {
		d, ok := app.DescriptorFor(kind)
		if !ok {
			t.Fatalf("%s descriptor is missing", kind)
		}
		if d.Engine != engine {
			t.Errorf("%s engine = %q, want %q", kind, d.Engine, engine)
		}
	}

	layers := mimic.RenameLayers([]transport.Layer{
		{Kind: "mux", Type: "httpstream", Engine: "shttps"},
		{Kind: "pipe", Type: "httpstream", Engine: "shttps", Name: "alice"},
	}, "jellyfin", "shttps")
	for _, layer := range layers {
		if layer.Type != "jellyfin" || layer.Engine != "shttps" {
			t.Errorf("layer = %+v, want type jellyfin / engine shttps", layer)
		}
	}

	agg := transport.NewStatsAggregatorWithTTL(time.Nanosecond)
	stats := agg.Update([]transport.Layer{
		{Kind: "mux", Type: "bond", Snapshot: transport.Snapshot{UsefulSent: 100}},
		{Kind: "pipe", Type: "jellyfin", Engine: "shttps", Name: "jellyfin",
			Snapshot: transport.Snapshot{NetworkSent: 200}},
	})
	if len(stats.Subflows) != 1 {
		t.Fatalf("subflows = %d, want 1", len(stats.Subflows))
	}
	if stats.Subflows[0].Type != "jellyfin" || stats.Subflows[0].Engine != "shttps" {
		t.Fatalf("subflow = %+v, want type jellyfin / engine shttps", stats.Subflows[0])
	}
}
