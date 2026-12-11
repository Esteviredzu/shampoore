package panel

import (
	"slices"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
)

func TestTemplateCatalogExposesMultiKind(t *testing.T) {
	catalog := LoadTemplateCatalog()
	if catalog.MultiKind == "" {
		t.Fatal("catalog multi_kind is empty")
	}
	if len(catalog.Templates) == 0 {
		t.Fatal("catalog has no templates")
	}
	found := false
	for _, tpl := range catalog.Templates {
		if tpl.Kind == catalog.MultiKind {
			found = true
			if !tpl.Capabilities.Multi {
				t.Fatalf("%s is multi_kind but caps.multi=false", tpl.Kind)
			}
			if len(tpl.Capabilities.Strategies) == 0 {
				t.Fatalf("%s exposes no multi strategies", tpl.Kind)
			}
		}
	}
	if !found {
		t.Fatalf("multi_kind %q is not in the template list", catalog.MultiKind)
	}
}

func TestFieldRolesSurviveTemplateProjection(t *testing.T) {
	templates := LoadTemplates()
	for _, tpl := range templates {
		if tpl.Kind != "raw_ws" {
			continue
		}
		roles := map[app.FieldRole]bool{}
		for _, f := range tpl.Fields {
			if f.Role != app.RoleNone {
				roles[f.Role] = true
			}
		}
		want := map[app.FieldRole]bool{app.RoleDecoyRepo: true}
		for role := range want {
			if !roles[role] {
				t.Fatalf("raw_ws public roles = %v, want %v", roles, role)
			}
		}
		for _, role := range []app.FieldRole{app.RoleIdentity, app.RoleMultiuser} {
			if roles[role] {
				t.Fatalf("%s role leaked into /api/templates (Internal fields must be hidden)", role)
			}
		}
		return
	}
	t.Fatal("raw_ws template is missing")
}

func TestLoadTemplatesExposesCapabilities(t *testing.T) {
	templates := LoadTemplates()
	byKind := make(map[string]Template, len(templates))
	for _, tpl := range templates {
		byKind[tpl.Kind] = tpl
	}
	rawWS, ok := byKind["raw_ws"]
	if !ok {
		t.Fatal("raw_ws template is missing")
	}
	if !rawWS.Capabilities.Deployable || !rawWS.Capabilities.DefaultRelay ||
		!rawWS.Capabilities.ClientConfig || !rawWS.Capabilities.ServerConfig ||
		!rawWS.Capabilities.Multiuser || !rawWS.Capabilities.Decoy {
		t.Fatalf("raw_ws capabilities = %+v", rawWS.Capabilities)
	}
	if len(rawWS.Capabilities.Secrets) == 0 {
		t.Fatal("raw_ws secrets are not exposed")
	}
	if !rawWS.Capabilities.SupportsRelay {
		t.Fatalf("raw_ws must expose supports_relay: %+v", rawWS.Capabilities)
	}
	if rawWS.DomainField != "server_url" || rawWS.DefaultScheme != "wss" {
		t.Fatalf("raw_ws domain metadata = %q/%q", rawWS.DomainField, rawWS.DefaultScheme)
	}
	if yandex, ok := byKind["yandex"]; ok && yandex.Capabilities.SupportsRelay {
		t.Fatalf("yandex must not expose supports_relay: %+v", yandex.Capabilities)
	}
	livekit, ok := byKind["livekit_datachannel"]
	if !ok {
		t.Fatal("livekit_datachannel template is missing")
	}
	if livekit.DefaultScheme != "https" {
		t.Fatalf("livekit default scheme = %q, want https", livekit.DefaultScheme)
	}
	var signalURL string
	for _, f := range livekit.Fields {
		if f.Key == "signal_url" {
			signalURL = f.Placeholder
			if !f.Required {
				t.Fatal("livekit signal_url must be required")
			}
		}
	}
	if signalURL != "https://example.com" {
		t.Fatalf("livekit signal_url placeholder = %q", signalURL)
	}
	multi, ok := byKind["multi"]
	if !ok {
		t.Fatal("multi template is missing")
	}
	if !multi.Capabilities.Multi || len(multi.Capabilities.Strategies) != 2 {
		t.Fatalf("multi capabilities = %+v", multi.Capabilities)
	}
}

func TestTemplatesHideInternalFields(t *testing.T) {
	wantBasic := map[string][]string{
		"raw_ws":                  {"server_url", "decoy_repo_url", "password"},
		"jellyfin":                {"url", "secret"},
		"silo":                    {"endpoint", "bucket", "access_key", "secret_key"},
		"livekit_datachannel":     {"signal_url", "api_key", "api_secret"},
		"yandex":                  {"hash"},
		"yandex_telemost_raw":     {"conference_link"},
		"yandex_telemost_squares": {"conference_link"},
	}

	basicByKind := make(map[string][]string)
	fieldsByKind := make(map[string]map[string]app.Field)
	for _, tpl := range LoadTemplates() {
		fields := make(map[string]app.Field, len(tpl.Fields))
		basic := make([]string, 0, len(tpl.Fields))
		for _, f := range tpl.Fields {
			fields[f.Key] = f
			if !f.Advanced {
				basic = append(basic, f.Key)
			}
			if f.Internal {
				t.Errorf("%s: internal field %q leaked into the panel template", tpl.Kind, f.Key)
			}
			if f.Advanced && f.Required {
				t.Errorf("%s: advanced field %q must not be required", tpl.Kind, f.Key)
			}
			if f.Key == "user_id" || f.Key == "multiuser" {
				t.Errorf("%s: panel-managed field %q must stay internal", tpl.Kind, f.Key)
			}
		}
		basicByKind[tpl.Kind] = basic
		fieldsByKind[tpl.Kind] = fields
	}

	for kind, want := range wantBasic {
		got, ok := basicByKind[kind]
		if !ok {
			t.Errorf("%s: template is missing", kind)
			continue
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: basic fields = %v, want %v", kind, got, want)
		}
		fields := fieldsByKind[kind]
		for _, key := range want {
			f, ok := fields[key]
			if !ok {
				t.Errorf("%s: basic field %q is missing", kind, key)
				continue
			}
			if key == "decoy_repo_url" {
				if f.Required {
					t.Errorf("%s: %q must stay optional on the main screen", kind, key)
				}
				continue
			}
			if !f.Required {
				t.Errorf("%s: basic field %q must be required", kind, key)
			}
		}
	}

	rawRoom, ok := fieldsByKind["raw_ws"]["room"]
	if !ok {
		t.Fatal("raw_ws room field is missing")
	}
	if !rawRoom.Advanced || rawRoom.Required || rawRoom.Default != "tunnel-1" {
		t.Fatalf("raw_ws room metadata = %+v (want advanced, optional, default tunnel-1)", rawRoom)
	}

	lkRoom, ok := fieldsByKind["livekit_datachannel"]["room"]
	if !ok {
		t.Fatal("livekit_datachannel room field is missing")
	}
	if !lkRoom.Advanced || lkRoom.Required || lkRoom.Default != "room-1" {
		t.Fatalf("livekit_datachannel room metadata = %+v (want advanced, optional, default room-1)", lkRoom)
	}
	if slices.Contains(wantBasic["livekit_datachannel"], "room") {
		t.Fatal("livekit_datachannel room must not be a basic field")
	}
}

func TestTemplateCatalogExposesEngine(t *testing.T) {
	catalog := LoadTemplateCatalog()
	byKind := make(map[string]Template, len(catalog.Templates))
	for _, tpl := range catalog.Templates {
		byKind[tpl.Kind] = tpl
	}

	want := map[string]string{
		"raw_ws":                  "sws",
		"jellyfin":                "shttps",
		"silo":                    "sobj",
		"livekit_datachannel":     "rtc",
		"yandex":                  "board",
		"yandex_telemost_raw":     "meet",
		"yandex_telemost_squares": "meet",
	}
	for kind, engine := range want {
		tpl, ok := byKind[kind]
		if !ok {
			t.Fatalf("template %q is missing", kind)
		}
		if tpl.Engine != engine {
			t.Errorf("%s engine = %q, want %q", kind, tpl.Engine, engine)
		}
		if tpl.EngineDisplay == "" {
			t.Errorf("%s has no engine_display_name", kind)
		}
	}
	if multi, ok := byKind[catalog.MultiKind]; ok {
		if multi.Engine != "" {
			t.Errorf("aggregator %s must not declare an engine, got %q", multi.Kind, multi.Engine)
		}
	}
}
