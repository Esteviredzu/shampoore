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
		if tpl.Kind != "sws" {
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
				t.Fatalf("sws public roles = %v, want %v", roles, role)
			}
		}
		for _, role := range []app.FieldRole{app.RoleIdentity, app.RoleMultiuser} {
			if roles[role] {
				t.Fatalf("%s role leaked into /api/templates (Internal fields must be hidden)", role)
			}
		}
		return
	}
	t.Fatal("sws template is missing")
}

func TestLoadTemplatesExposesCapabilities(t *testing.T) {
	templates := LoadTemplates()
	byKind := make(map[string]Template, len(templates))
	for _, tpl := range templates {
		byKind[tpl.Kind] = tpl
	}
	sws, ok := byKind["sws"]
	if !ok {
		t.Fatal("sws template is missing")
	}
	if !sws.Capabilities.Deployable || !sws.Capabilities.DefaultRelay ||
		!sws.Capabilities.ClientConfig || !sws.Capabilities.ServerConfig ||
		!sws.Capabilities.Multiuser || !sws.Capabilities.Decoy {
		t.Fatalf("sws capabilities = %+v", sws.Capabilities)
	}
	if len(sws.Capabilities.Secrets) == 0 {
		t.Fatal("sws secrets are not exposed")
	}
	if !sws.Capabilities.SupportsRelay {
		t.Fatalf("sws must expose supports_relay: %+v", sws.Capabilities)
	}
	if sws.DomainField != "server_url" || sws.DefaultScheme != "wss" {
		t.Fatalf("sws domain metadata = %q/%q", sws.DomainField, sws.DefaultScheme)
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

func TestVKCloudS3Template(t *testing.T) {
	templates := LoadTemplates()
	var tpl *Template
	for i := range templates {
		if templates[i].Kind == "vks3" {
			tpl = &templates[i]
			break
		}
	}
	if tpl == nil {
		t.Fatal("vks3 template is missing")
	}
	if tpl.Engine != "sobj" {
		t.Fatalf("engine = %q", tpl.Engine)
	}
	if tpl.Capabilities.SupportsRelay {
		t.Fatal("vks3 must not offer a relay node")
	}
	if !tpl.Capabilities.Multiuser {
		t.Fatal("vks3 must default to a multiuser exit")
	}
	if tpl.DomainField != "endpoint" || tpl.DefaultScheme != "https" {
		t.Fatalf("domain = %q/%q", tpl.DomainField, tpl.DefaultScheme)
	}

	fields := make(map[string]app.Field, len(tpl.Fields))
	for _, f := range tpl.Fields {
		fields[f.Key] = f
	}
	endpoint, ok := fields["endpoint"]
	if !ok || endpoint.Default != "hb.ru-msk.vkcloud-storage.ru" {
		t.Fatalf("endpoint default = %+v", endpoint)
	}
	if endpoint.Required {
		t.Fatal("endpoint must be optional: it has a default")
	}
	bucket, ok := fields["bucket"]
	if !ok {
		t.Fatal("bucket field is missing")
	}
	if bucket.Required || bucket.Advanced {
		t.Fatalf("bucket must be a visible optional field: %+v", bucket)
	}
	for _, key := range []string{"access_key", "secret_key"} {
		f, ok := fields[key]
		if !ok || !f.Required {
			t.Fatalf("%s must be required: %+v", key, f)
		}
	}
	region, ok := fields["region"]
	if !ok || !region.Advanced || region.Required || region.Default != "ru-msk" {
		t.Fatalf("region = %+v", region)
	}

	for _, key := range []string{"user_id", "multiuser", "tunnel_id", "use_ssl"} {
		if _, leaked := fields[key]; leaked {
			t.Fatalf("internal field %q leaked into the panel template", key)
		}
	}
	descriptor, ok := app.DescriptorFor("vks3")
	if !ok {
		t.Fatal("vks3 descriptor is missing")
	}
	if !descriptor.HasField("tunnel_id") {
		t.Fatal("tunnel_id must be declared on the descriptor")
	}
	if field, pinned := descriptor.FieldByRole(app.RoleNamespace); pinned {
		t.Fatalf("vks3 provisions its own tunnel_id; %q must not be pinned to route-<id>", field.Key)
	}
	if tpl.Capabilities.Secrets == nil {
		t.Fatal("vks3 must declare provisioned secrets")
	}
	secrets := make(map[string]bool, len(tpl.Capabilities.Secrets))
	for _, spec := range tpl.Capabilities.Secrets {
		secrets[spec.Key] = true
	}
	if !secrets["bucket"] || !secrets["tunnel_id"] {
		t.Fatalf("secrets = %v", secrets)
	}
}

func TestTemplatesHideInternalFields(t *testing.T) {
	wantBasic := map[string][]string{
		"sws":                     {"server_url", "decoy_repo_url", "password"},
		"jellyfin":                {"url", "secret"},
		"silo":                    {"endpoint", "bucket", "access_key", "secret_key"},
		"livekit_datachannel":     {"signal_url", "api_key", "api_secret", "decoy_repo_url"},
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

	rawRoom, ok := fieldsByKind["sws"]["room"]
	if !ok {
		t.Fatal("sws room field is missing")
	}
	if !rawRoom.Advanced || rawRoom.Required || rawRoom.Default != "tunnel-1" {
		t.Fatalf("sws room metadata = %+v (want advanced, optional, default tunnel-1)", rawRoom)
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
		"sws":                     "sws",
		"jellyfin":                "shttps",
		"silo":                    "sobj",
		"vks3":                    "sobj",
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
