package mobile

import (
	"encoding/json"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
)

func TestGetTransportSchemasHidesInternalAndServerOnlyFields(t *testing.T) {
	var schemas []TransportSchema
	if err := json.Unmarshal([]byte(GetTransportSchemas()), &schemas); err != nil {
		t.Fatalf("GetTransportSchemas is not valid JSON: %v", err)
	}
	if len(schemas) == 0 {
		t.Fatal("GetTransportSchemas returned no transports")
	}
	for _, schema := range schemas {
		for _, f := range schema.Fields {
			if f.Internal {
				t.Errorf("%s: internal field %q leaked into the client schema", schema.Kind, f.Key)
			}
			if f.ServerOnly {
				t.Errorf("%s: server-only field %q leaked into the client schema", schema.Kind, f.Key)
			}
			switch f.Role {
			case app.RoleServerOnly, app.RoleDecoyRepo:
				t.Errorf("%s: field %q has server role %q", schema.Kind, f.Key, f.Role)
			}
		}
	}
}

func TestGetTransportSchemasCarriesEngineAndDomain(t *testing.T) {
	var schemas []TransportSchema
	if err := json.Unmarshal([]byte(GetTransportSchemas()), &schemas); err != nil {
		t.Fatalf("GetTransportSchemas: %v", err)
	}
	byKind := make(map[string]TransportSchema, len(schemas))
	for _, s := range schemas {
		byKind[s.Kind] = s
	}
	cases := []struct {
		kind, engine, domain, scheme string
	}{
		{"sws", "sws", "server_url", "wss"},
		{"jellyfin", "shttps", "url", "https"},
		{"silo", "sobj", "endpoint", "https"},
		{"vks3", "sobj", "endpoint", "https"},
		{"livekit_datachannel", "rtc", "signal_url", "https"},
	}
	for _, c := range cases {
		got, ok := byKind[c.kind]
		if !ok {
			t.Errorf("%s: missing from schemas", c.kind)
			continue
		}
		if got.Engine != c.engine {
			t.Errorf("%s: engine = %q, want %q", c.kind, got.Engine, c.engine)
		}
		if got.EngineDisplay == "" {
			t.Errorf("%s: engine_display_name is empty", c.kind)
		}
		if got.DomainField != c.domain {
			t.Errorf("%s: domain_field = %q, want %q", c.kind, got.DomainField, c.domain)
		}
		if got.DefaultScheme != c.scheme {
			t.Errorf("%s: default_scheme = %q, want %q", c.kind, got.DefaultScheme, c.scheme)
		}
	}
}

func TestGetTransportSchemasDropsServerOnlyTransports(t *testing.T) {

	testOnly := map[string]struct{}{"mobiletest": {}}
	var schemas []TransportSchema
	if err := json.Unmarshal([]byte(GetTransportSchemas()), &schemas); err != nil {
		t.Fatalf("GetTransportSchemas: %v", err)
	}
	for _, s := range schemas {
		if _, ok := testOnly[s.Kind]; ok {
			continue
		}
		d, ok := app.DescriptorFor(s.Kind)
		if !ok {
			t.Fatalf("%s: descriptor missing", s.Kind)
		}
		if d.Caps.Client == nil && d.Caps.Multi == nil {
			t.Errorf("%s: transport without client capability is exposed to devices", s.Kind)
		}
	}
}
