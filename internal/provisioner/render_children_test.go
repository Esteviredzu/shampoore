package provisioner

import (
	"encoding/json"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/routeplan"
)

func TestRenderExitRunsChildAndMultiSideBySide(t *testing.T) {
	relay := panelstore.Node{
		ID: 1, Name: "relay", IsRelay: true, GeneratedSecrets: secretsFor("relay"),
	}
	exit := panelstore.Node{
		ID: 2, Name: "exit", IsExit: true, NodeSecret: "exit-secret", GeneratedSecrets: secretsFor("exit"),
	}
	childA := panelstore.Route{
		ID: 7, Name: "raw-a", RelayNodeID: relay.ID, ExitNodeID: exit.ID,
		TransportType: TransportRawWS, Transport: testTransport(TransportRawWS, "a.example.com"), Enabled: true,
	}
	childB := panelstore.Route{
		ID: 8, Name: "raw-b", RelayNodeID: relay.ID, ExitNodeID: exit.ID,
		TransportType: TransportRawWS, Transport: testTransport(TransportRawWS, "b.example.com"), Enabled: true,
	}
	multi := panelstore.Route{
		ID: 9, Name: "bond", RelayNodeID: relay.ID, ExitNodeID: exit.ID,
		TransportType: TransportMulti, MultiStrategy: MultiStrategyBond,
		SubRouteIDs: []int64{childA.ID, childB.ID}, Enabled: true,
	}
	user := panelstore.User{ID: "alice", Name: "Alice", Enabled: true}
	routes := []panelstore.Route{childA, childB, multi}

	files, err := RenderExit(exit, routes, []panelstore.Node{relay, exit}, RenderOptions{
		PanelURL: "https://panel.example.com",
		Users:    []panelstore.User{user},
	})
	if err != nil {
		t.Fatalf("render exit: %v", err)
	}
	m := fileMap(files)
	decode := func(name string) app.Settings {
		t.Helper()
		file, ok := m[name]
		if !ok {
			t.Fatalf("missing %s in %v", name, keysOf(m))
		}
		var settings app.Settings
		if err := json.Unmarshal(file.Data, &settings); err != nil {
			t.Fatalf("decode %s: %v", name, err)
		}
		return settings
	}
	room := func(settings app.Settings) string {
		t.Helper()
		var raw map[string]any
		if err := json.Unmarshal(settings.Transport, &raw); err != nil {
			t.Fatalf("decode transport: %v", err)
		}
		value, _ := raw["room"].(string)
		return value
	}
	if got := room(decode("configs/route-7.json")); got != "route-7" {
		t.Fatalf("standalone child room = %q, want route-7", got)
	}
	if got := room(decode("configs/route-8.json")); got != "route-8" {
		t.Fatalf("standalone child room = %q, want route-8", got)
	}

	multiCfg := decode("configs/route-9.json")
	var payload struct {
		Transports []struct {
			Type      string          `json:"type"`
			Transport json.RawMessage `json:"transport"`
		} `json:"transports"`
	}
	if err := json.Unmarshal(multiCfg.Transport, &payload); err != nil {
		t.Fatalf("decode multi: %v", err)
	}
	if len(payload.Transports) != 2 {
		t.Fatalf("multi transports = %d", len(payload.Transports))
	}
	wantRooms := map[int64]string{
		childA.ID: "route-9-7",
		childB.ID: "route-9-8",
	}
	for _, child := range payload.Transports {
		var raw map[string]any
		if err := json.Unmarshal(child.Transport, &raw); err != nil {
			t.Fatal(err)
		}
		got, _ := raw["room"].(string)
		if got == "" {
			t.Fatalf("multi child %s has no room: %v", child.Type, raw)
		}
		matched := false
		for _, want := range wantRooms {
			if got == want {
				matched = true
			}
		}
		if !matched {
			t.Fatalf("multi child room = %q, want one of %v", got, wantRooms)
		}
	}

	instances, err := routeplan.RelayInstances(relay, routes, []panelstore.Node{relay, exit}, false)
	if err != nil {
		t.Fatalf("relay instances: %v", err)
	}
	if len(instances) != 2 {
		t.Fatalf("relay instances = %d, want one per child (2)", len(instances))
	}
	for _, instance := range instances {
		if instance.RouteID == multi.ID {
			t.Fatalf("multi duplicated a relay instance: %+v", instance)
		}
	}
}
