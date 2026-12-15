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

func TestStandaloneRouteAPI(t *testing.T) {
	api, store, _, _ := newControlTestAPI(t)
	h := api.Handler()
	ctx := context.Background()

	relay, err := store.CreateNode(ctx, panelstore.Node{
		Name: "relay-saas", SSHHost: "203.0.113.40", IsRelay: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	exit, err := store.CreateNode(ctx, panelstore.Node{Name: "exit-saas", SSHHost: "198.51.100.40", IsExit: true})
	if err != nil {
		t.Fatal(err)
	}

	bad := `{"name":"bad-raw","exit_node_id":` + itoa(exit.ID) + `,"transport_type":"raw_ws","transport":{"server_url":"wss://ws.example.com","endpoint":"wss://ws.example.com","signal_url":"wss://ws.example.com","url":"wss://ws.example.com","password":"ws-test","bucket":"bucket-test"},"enabled":true}`
	if rec := perform(h, http.MethodPost, "/api/routes", bad, authRequest()); rec.Code != http.StatusBadRequest {
		t.Fatalf("raw_ws without relay = %d: %s", rec.Code, rec.Body.String())
	}

	saas := `{"name":"yandex-direct","exit_node_id":` + itoa(exit.ID) +
		`,"transport_type":"yandex","transport":{"hash":"0123456789abcdef0123456789abcdef"},"enabled":true}`
	rec := perform(h, http.MethodPost, "/api/routes", saas, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create yandex route = %d: %s", rec.Code, rec.Body.String())
	}
	var yandex panelstore.Route
	if err := json.Unmarshal(rec.Body.Bytes(), &yandex); err != nil {
		t.Fatal(err)
	}
	user, err := store.CreateUser(ctx, panelstore.User{Name: "saas-user", Enabled: true})
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	pubSettings, err := store.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pubSettings.PublicDomain = "panel.example.com"
	pubSettings.SetSubscriptionsEnabled(true)
	if _, err := store.UpdateSettings(ctx, pubSettings); err != nil {
		t.Fatalf("enable subscriptions: %v", err)
	}
	rec = perform(api.PublicHandler(), http.MethodGet, "/sub/"+user.SubToken+"?format=json", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("subscription = %d: %s", rec.Code, rec.Body.String())
	}
	var subscribed []app.Settings
	if err := json.Unmarshal(rec.Body.Bytes(), &subscribed); err != nil {
		t.Fatal(err)
	}
	var yandexSettings *app.Settings
	for i := range subscribed {
		if subscribed[i].Type == "yandex" {
			yandexSettings = &subscribed[i]
			break
		}
	}
	if yandexSettings == nil {
		t.Fatalf("yandex settings missing from subscription: %s", rec.Body.String())
	}
	if yandexSettings.UserID != user.ID || yandexSettings.EncryptionPassword != user.EncryptionPassword {
		t.Fatalf("subscription identity = %+v", yandexSettings)
	}
	if yandexSettings.ExitNodeID != itoa(exit.ID) {
		t.Fatalf("subscription exit = %q", yandexSettings.ExitNodeID)
	}
	if !strings.Contains(string(yandexSettings.Transport), "0123456789abcdef0123456789abcdef") {
		t.Fatalf("subscription lost the transport hash: %s", yandexSettings.Transport)
	}

	selfHosted := `{"name":"raw-relay","relay_node_id":` + itoa(relay.ID) + `,"exit_node_id":` + itoa(exit.ID) +
		`,"transport_type":"raw_ws","transport":{"server_url":"wss://ws.example.com","endpoint":"wss://ws.example.com","signal_url":"wss://ws.example.com","url":"wss://ws.example.com","password":"ws-test","bucket":"bucket-test"},"enabled":true}`
	rec = perform(h, http.MethodPost, "/api/routes", selfHosted, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create raw_ws route = %d: %s", rec.Code, rec.Body.String())
	}

	multi := `{"name":"multi-standalone","exit_node_id":` + itoa(exit.ID) +
		`,"transport_type":"multi","multi_strategy":"bond","transports":[` +
		`{"type":"raw_ws","relay_node_id":` + itoa(relay.ID) + `,"transport":{"server_url":"wss://ws2.example.com"}},` +
		`{"type":"yandex","transport":{"hash":"0123456789abcdef0123456789abcdef"}}` +
		`],"enabled":true}`
	rec = perform(h, http.MethodPost, "/api/routes", multi, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create multi route = %d: %s", rec.Code, rec.Body.String())
	}
	var created panelstore.Route
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.RelayNodeID != 0 || len(created.Transports) != 2 || created.Transports[0].RelayNodeID != relay.ID || created.Transports[1].RelayNodeID != 0 {
		t.Fatalf("multi route = %+v", created)
	}
}
