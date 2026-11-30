package provisioner

import (
	"encoding/json"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

func TestRenderExitWritesPerUserEncryptionPassword(t *testing.T) {
	relay := panelstore.Node{
		ID: 4, Name: "relay", IsRelay: true,
		GeneratedSecrets: secretsFor("relay"),
	}
	exit := panelstore.Node{
		ID: 5, Name: "exit", IsExit: true,
		NodeSecret:       "exit-secret",
		GeneratedSecrets: secretsFor("exit"),
	}
	route := panelstore.Route{
		ID: 9, Name: "route-9", RelayNodeID: relay.ID, ExitNodeID: exit.ID,
		TransportType: "jellyfin", Transport: testTransport("jellyfin", "media.example.com"),
		UserID: "route-9", Enabled: true,
	}
	users := []panelstore.User{
		{ID: "route-9", Name: "service", IsService: true, Enabled: true, EncryptionPassword: "service-key", AllowedRouteIDs: []int64{route.ID}},
		{ID: "alice", Name: "Alice", Enabled: true, EncryptionPassword: "alice-key", AllowedRouteIDs: []int64{route.ID}},
		{ID: "bob", Name: "Bob", Enabled: true, EncryptionPassword: "bob-key", AllowedRouteIDs: []int64{route.ID + 1}},
		{ID: "carol", Name: "Carol", Enabled: false, EncryptionPassword: "carol-key"},
	}
	files, err := RenderExit(exit, []panelstore.Route{route}, []panelstore.Node{relay, exit},
		RenderOptions{PanelURL: "https://panel.example.com", Users: users})
	if err != nil {
		t.Fatalf("render exit: %v", err)
	}
	cfgFile, ok := fileMap(files)["configs/route-9.json"]
	if !ok {
		t.Fatal("missing exit config")
	}
	var settings app.Settings
	if err := json.Unmarshal(cfgFile.Data, &settings); err != nil {
		t.Fatalf("config json: %v", err)
	}
	var transport struct {
		Users []auth.UserSpec `json:"users"`
	}
	if err := json.Unmarshal(settings.Transport, &transport); err != nil {
		t.Fatalf("transport users: %v", err)
	}
	keys := map[string]string{}
	for _, spec := range transport.Users {
		keys[spec.UserID] = spec.EncryptionPassword
	}
	if keys["route-9"] != "service-key" || keys["alice"] != "alice-key" || keys["bob"] != "bob-key" {
		t.Fatalf("exit user keys = %+v", keys)
	}
	if _, ok := keys["carol"]; ok {
		t.Fatalf("disabled user leaked into the exit config: %+v", keys)
	}
}
