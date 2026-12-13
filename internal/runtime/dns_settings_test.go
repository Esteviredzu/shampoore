package runtime

import (
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
)

func settingsWith(values app.Values) *app.Settings {
	return &app.Settings{Type: "multi", Advanced: values}
}

func TestDNSSettingsDefaults(t *testing.T) {
	cfg := DNSSettingsFrom(settingsWith(app.NewValues()))
	if !cfg.Enabled {
		t.Fatal("DNS interception must be on by default")
	}
	if cfg.BlockQuic {
		t.Fatal("block_quic must be off by default")
	}
	if cfg.DoHHost == "" || cfg.DoHPath == "" {
		t.Fatalf("DoH endpoint is unset: %+v", cfg)
	}
	if len(cfg.Upstreams) == 0 {
		t.Fatal("no plaintext upstreams")
	}
}

func TestDNSSettingsOverride(t *testing.T) {
	values := app.NewValues()
	values["dns_intercept"] = false
	values["block_quic"] = true
	values["dns_doh_host"] = "resolver.example"
	values["dns_doh_path"] = "/q"

	cfg := DNSSettingsFrom(settingsWith(values))
	if cfg.Enabled {
		t.Fatal("dns_intercept=false was ignored")
	}
	if !cfg.BlockQuic {
		t.Fatal("block_quic=true was ignored")
	}
	if cfg.DoHHost != "resolver.example" || cfg.DoHPath != "/q" {
		t.Fatalf("DoH endpoint = %+v", cfg)
	}
}
