package panel

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

func TestSubscriptionExportsEveryEnabledRoute(t *testing.T) {
	api, store, _, _ := newControlTestAPI(t)
	ctx := context.Background()

	relay, err := store.CreateNode(ctx, panelstore.Node{Name: "relay-all", IsRelay: true})
	if err != nil {
		t.Fatal(err)
	}
	exit, err := store.CreateNode(ctx, panelstore.Node{Name: "exit-all", IsExit: true})
	if err != nil {
		t.Fatal(err)
	}

	singles := []struct {
		name string
		kind string
		raw  string
	}{
		{"single-raw", TransportRawWS, `{"server_url":"wss://ws.example.com"}`},
		{"single-silo", TransportSilo, `{"endpoint":"https://s3.example.com"}`},
		{"single-jellyfin", "jellyfin", `{"url":"https://media.example.com"}`},
		{"single-livekit", TransportLiveKit, `{"signal_url":"wss://lk.example.com","room":"room-1"}`},
		{"single-yandex", "yandex", `{"hash":"0123456789abcdef0123456789abcdef"}`},
		{"single-telemost-raw", "yandex_telemost_raw", `{"conference_link":"https://telemost.yandex.ru/j/abc123"}`},
		{"single-telemost-squares", "yandex_telemost_squares", `{"conference_link":"https://telemost.yandex.ru/j/def456"}`},
	}
	routes := make(map[string]panelstore.Route, len(singles))
	var allIDs []int64
	for _, item := range singles {
		route := panelstore.Route{
			Name:          item.name,
			ExitNodeID:    exit.ID,
			TransportType: item.kind,
			Transport:     json.RawMessage(item.raw),
			Enabled:       true,
		}
		switch item.kind {
		case TransportRawWS, TransportSilo, TransportLiveKit, "jellyfin":
			route.RelayNodeID = relay.ID
		}
		created, err := store.CreateRoute(ctx, route)
		if err != nil {
			t.Fatalf("create %s: %v", item.name, err)
		}
		routes[item.name] = created
		allIDs = append(allIDs, created.ID)
	}

	createMulti := func(name, strategy string, children ...string) panelstore.Route {
		ids := make([]int64, 0, len(children))
		for _, child := range children {
			ids = append(ids, routes[child].ID)
		}
		multi, err := store.CreateRoute(ctx, panelstore.Route{
			Name:          name,
			TransportType: TransportMulti,
			MultiStrategy: strategy,
			SubRouteIDs:   ids,
			Enabled:       true,
		})
		if err != nil {
			t.Fatalf("create multi %s: %v", name, err)
		}
		allIDs = append(allIDs, multi.ID)
		return multi
	}
	bond := createMulti("agg-bond", MultiStrategyBond, "single-raw", "single-silo")
	flow := createMulti("agg-flow", MultiStrategyFlowMux, "single-jellyfin", "single-livekit")

	user, err := store.CreateUser(ctx, panelstore.User{
		Name: "coverage", Enabled: true, AllowedRouteIDs: allIDs,
	})
	if err != nil {
		t.Fatal(err)
	}
	public, err := store.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	public.PublicDomain = "panel.example.com"
	public.SetSubscriptionsEnabled(true)
	if _, err := store.UpdateSettings(ctx, public); err != nil {
		t.Fatal(err)
	}

	rec := perform(api.PublicHandler(), http.MethodGet, "/sub/"+user.SubToken+"?format=json", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("subscription = %d: %s", rec.Code, rec.Body.String())
	}
	var settings []app.Settings
	if err := json.Unmarshal(rec.Body.Bytes(), &settings); err != nil {
		t.Fatal(err)
	}
	if len(settings) != len(singles)+2 {
		t.Fatalf("settings = %d, want %d", len(settings), len(singles)+2)
	}

	byName := make(map[string]app.Settings, len(settings))
	for _, setting := range settings {
		link, err := app.EncodeURL(&setting)
		if err != nil {
			t.Fatalf("encode %q: %v", setting.Name, err)
		}
		parsed, err := app.ParseURL(link)
		if err != nil {
			t.Fatalf("parse %q: %v", setting.Name, err)
		}
		if parsed.UserID != user.ID || parsed.EncryptionPassword != user.EncryptionPassword {
			t.Fatalf("%q link identity = %q/%q, want %q/%q",
				setting.Name, parsed.UserID, parsed.EncryptionPassword, user.ID, user.EncryptionPassword)
		}
		if parsed.ExitNodeID != itoa(exit.ID) {
			t.Fatalf("%q link exit = %q", setting.Name, parsed.ExitNodeID)
		}
		if strings.Contains(link, "t64=") {
			t.Fatalf("%q link still carries t64: %s", setting.Name, link)
		}
		byName[setting.Name] = setting
	}
	for _, name := range []string{"single-raw", "single-silo", "single-jellyfin", "single-livekit", "single-yandex", "single-telemost-raw", "single-telemost-squares", "agg-bond", "agg-flow"} {
		if _, ok := byName[name]; !ok {
			t.Fatalf("subscription is missing %q", name)
		}
	}
	_ = flow

	assertTransportField := func(name, key, want string) {
		t.Helper()
		var raw map[string]any
		if err := json.Unmarshal(byName[name].Transport, &raw); err != nil {
			t.Fatalf("%s transport: %v", name, err)
		}
		if got, _ := raw[key].(string); got != want {
			t.Fatalf("%s %s = %q, want %q", name, key, got, want)
		}
	}
	assertTransportField("single-raw", "room", "route-"+itoa(routes["single-raw"].ID))
	assertTransportField("single-silo", "tunnel_id", "route-"+itoa(routes["single-silo"].ID))
	assertTransportField("single-yandex", "namespace", "route-"+itoa(routes["single-yandex"].ID))
	assertTransportField("single-telemost-raw", "namespace", "route-"+itoa(routes["single-telemost-raw"].ID))
	assertTransportField("single-telemost-squares", "namespace", "route-"+itoa(routes["single-telemost-squares"].ID))

	type multiChild struct {
		Type      string          `json:"type"`
		Transport json.RawMessage `json:"transport"`
	}
	type multiPayload struct {
		Strategy   string       `json:"strategy"`
		Transports []multiChild `json:"transports"`
	}
	var bondPayload multiPayload
	if err := json.Unmarshal(byName["agg-bond"].Transport, &bondPayload); err != nil {
		t.Fatalf("decode bond: %v", err)
	}
	if bondPayload.Strategy != MultiStrategyBond || len(bondPayload.Transports) != 2 {
		t.Fatalf("bond payload = %+v", bondPayload)
	}
	wantBond := map[string]string{
		TransportRawWS: "route-" + itoa(bond.ID) + "-" + itoa(routes["single-raw"].ID),
		TransportSilo:  "route-" + itoa(bond.ID) + "-" + itoa(routes["single-silo"].ID),
	}
	for _, child := range bondPayload.Transports {
		var raw map[string]any
		if err := json.Unmarshal(child.Transport, &raw); err != nil {
			t.Fatalf("decode bond child %s: %v", child.Type, err)
		}
		key := "tunnel_id"
		if child.Type == TransportRawWS {
			key = "room"
		}
		if got, _ := raw[key].(string); got != wantBond[child.Type] {
			t.Fatalf("bond %s %s = %q, want %q", child.Type, key, got, wantBond[child.Type])
		}
	}

	var flowPayload multiPayload
	if err := json.Unmarshal(byName["agg-flow"].Transport, &flowPayload); err != nil {
		t.Fatalf("decode flowmux: %v", err)
	}
	if flowPayload.Strategy != MultiStrategyFlowMux || len(flowPayload.Transports) != 2 {
		t.Fatalf("flowmux payload = %+v", flowPayload)
	}
	for _, child := range flowPayload.Transports {
		var raw map[string]any
		if err := json.Unmarshal(child.Transport, &raw); err != nil {
			t.Fatalf("decode flowmux child %s: %v", child.Type, err)
		}
		switch child.Type {
		case "jellyfin":
			if raw["namespace"] != "route-"+itoa(flow.ID)+"-"+itoa(routes["single-jellyfin"].ID) {
				t.Fatalf("flowmux jellyfin namespace = %v", raw["namespace"])
			}
		case TransportLiveKit:
			if raw["room_prefix"] != "route-"+itoa(flow.ID)+"-"+itoa(routes["single-livekit"].ID) {
				t.Fatalf("flowmux livekit room_prefix = %v", raw["room_prefix"])
			}
		}
	}
}
