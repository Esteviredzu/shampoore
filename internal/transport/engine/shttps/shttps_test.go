package shttps_test

import (
	"net/http"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/httpstream"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/mimic"
)

func TestSecondProfileReusesTheEngine(t *testing.T) {
	desc, ok := app.EngineFor(shttps.Kind)
	if !ok {
		t.Fatalf("engine %q is not registered", shttps.Kind)
	}
	if desc.DisplayName == "" || desc.Description == "" {
		t.Fatalf("engine descriptor is incomplete: %+v", desc)
	}

	const kind = "shttps_second_profile"
	spec := mimic.Spec{
		Kind:                 kind,
		DisplayName:          "Second HTTPS profile",
		Description:          "Proves the HTTPS engine is shared, not owned by jellyfin",
		Engine:               shttps.Kind,
		SecretKey:            kind + "_secret",
		SecretField:          "secret",
		DomainField:          "url",
		DefaultScheme:        "https",
		DefaultUpstreamURL:   "http://example:8080",
		DefaultBrokerListen:  ":8099",
		RelayUpstream:        kind + "-broker:8099",
		RelayPortSpan:        2,
		RelaySignalPortIndex: 1,
		RelayCompose:         "  {{ .Name }}: {image: debian:bookworm-slim}\n",
		Defaults:             app.Values{"mux_flush_ms": 20, "mux_flush_threshold": 12000},
		Profile: httpstream.MimicProfile{
			Name:          kind,
			DownlinkSpecs: []httpstream.RequestSpec{{Method: http.MethodGet, Paths: []string{"/stream/{id}"}}},
			UplinkSpecs:   []httpstream.RequestSpec{{Method: http.MethodPost, Paths: []string{"/report"}}},
			Padding:       httpstream.Padding{MinPad: 8, MaxPad: 64},
		},
	}
	if err := mimic.Register(spec); err != nil {
		t.Fatalf("register second profile: %v", err)
	}
	mimic.RegisterClientBuilders(spec)
	mimic.RegisterServerBuilders(spec)

	d, ok := app.DescriptorFor(kind)
	if !ok {
		t.Fatal("second profile has no descriptor")
	}
	if d.Engine != shttps.Kind {
		t.Fatalf("engine = %q, want %q", d.Engine, shttps.Kind)
	}
	if info, ok := d.EngineInfo(); !ok || info.Kind != shttps.Kind {
		t.Fatalf("EngineInfo() = %+v, %v", info, ok)
	}

	if d.Defaults["mux_flush_ms"] == nil {
		t.Fatalf("defaults are not carried by the descriptor: %+v", d.Defaults)
	}
	if d.DomainField != "url" || d.DefaultScheme != "https" {
		t.Fatalf("domain metadata = %q/%q", d.DomainField, d.DefaultScheme)
	}
	for _, role := range []string{app.RoleClient, app.RoleServer} {
		if _, err := d.Builder(role); err != nil {
			t.Fatalf("%s builder: %v", role, err)
		}
	}

	grouped := false
	for _, other := range app.AllDescriptors() {
		if other.Kind == kind && other.Engine == shttps.Kind {
			grouped = true
		}
	}
	if !grouped {
		t.Fatalf("%q is not grouped under engine %q", kind, shttps.Kind)
	}
	if label := app.EngineLabel(kind); label == "" {
		t.Fatal("the engine label is empty for the second profile")
	}
}
