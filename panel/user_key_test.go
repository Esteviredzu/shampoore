package panel

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

func TestUserKeyIsExposedAndRotated(t *testing.T) {
	api, store, _, _ := newControlTestAPI(t)
	ctx := context.Background()

	relay, err := store.CreateNode(ctx, panelstore.Node{Name: "key-relay", SSHHost: "203.0.113.77", IsRelay: true})
	if err != nil {
		t.Fatal(err)
	}
	exit, err := store.CreateNode(ctx, panelstore.Node{Name: "key-exit", SSHHost: "198.51.100.77", IsExit: true})
	if err != nil {
		t.Fatal(err)
	}
	route, err := store.CreateRoute(ctx, panelstore.Route{
		Name: "key-route", RelayNodeID: relay.ID, ExitNodeID: exit.ID,
		TransportType: TransportRawWS,
		Transport:     []byte(`{"server_url":"wss://key.example.com","room":"room"}`),
		Enabled:       true,
	})
	if err != nil {
		t.Fatal(err)
	}
	user, err := store.CreateUser(ctx, panelstore.User{
		Name: "Key User", Enabled: true, AllowedRouteIDs: []int64{route.ID},
	})
	if err != nil {
		t.Fatal(err)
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
	rec := perform(api.PublicHandler(), http.MethodGet, "/sub/"+user.SubToken+"?format=json", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("subscription = %d: %s", rec.Code, rec.Body.String())
	}
	var settings []app.Settings
	if err := json.Unmarshal(rec.Body.Bytes(), &settings); err != nil {
		t.Fatal(err)
	}
	if len(settings) != 1 {
		t.Fatalf("subscription settings = %d, want 1", len(settings))
	}
	if settings[0].UserID != user.ID || settings[0].EncryptionPassword != user.EncryptionPassword {
		t.Fatalf("subscription identity = %q/%q, want %q/%q",
			settings[0].UserID, settings[0].EncryptionPassword, user.ID, user.EncryptionPassword)
	}

	rec = perform(api.Handler(), http.MethodGet, "/api/users/"+user.ID, "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("get user = %d: %s", rec.Code, rec.Body.String())
	}
	var view struct {
		EncryptionPassword string `json:"encryption_password"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &view); err != nil {
		t.Fatal(err)
	}
	if view.EncryptionPassword == "" || view.EncryptionPassword != user.EncryptionPassword {
		t.Fatalf("exposed key = %q, want %q", view.EncryptionPassword, user.EncryptionPassword)
	}

	rec = perform(api.Handler(), http.MethodPost, "/api/users/"+user.ID+"/rotate-key", "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("rotate key = %d: %s", rec.Code, rec.Body.String())
	}
	var rotated struct {
		EncryptionPassword string `json:"encryption_password"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &rotated); err != nil {
		t.Fatal(err)
	}
	if rotated.EncryptionPassword == "" || rotated.EncryptionPassword == user.EncryptionPassword {
		t.Fatalf("rotated key = %q", rotated.EncryptionPassword)
	}
	node, err := store.GetNode(ctx, exit.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !node.NeedsDeploy {
		t.Fatal("exit was not marked for deployment after key rotation")
	}
}
