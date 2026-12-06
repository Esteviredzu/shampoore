package provisioner

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

func TestRenderExitReusedSubRoutesGetPerParentNamespaces(t *testing.T) {
	relay := panelstore.Node{
		ID:               1,
		Name:             "relay",
		IsRelay:          true,
		GeneratedSecrets: secretsFor("relay"),
	}
	exit := panelstore.Node{
		ID:               2,
		Name:             "exit",
		IsExit:           true,
		NodeSecret:       "exit-secret",
		GeneratedSecrets: secretsFor("exit"),
	}
	childWS := panelstore.Route{
		ID: 7, Name: "route-raw", RelayNodeID: relay.ID, ExitNodeID: exit.ID,
		TransportType: TransportRawWS, Transport: testTransport(TransportRawWS, "ws.example.com"), Enabled: true,
	}
	childSilo := panelstore.Route{
		ID: 8, Name: "route-silo", RelayNodeID: relay.ID, ExitNodeID: exit.ID,
		TransportType: TransportSilo, Transport: testTransport(TransportSilo, "s3.example.com"), Enabled: true,
	}
	bond := panelstore.Route{
		ID: 9, Name: "bond-route", ExitNodeID: exit.ID,
		TransportType: TransportMulti, MultiStrategy: MultiStrategyBond,
		SubRouteIDs: []int64{childWS.ID, childSilo.ID}, Enabled: true,
	}
	flow := panelstore.Route{
		ID: 10, Name: "flowmux-route", ExitNodeID: exit.ID,
		TransportType: TransportMulti, MultiStrategy: MultiStrategyFlowMux,
		SubRouteIDs: []int64{childWS.ID, childSilo.ID}, Enabled: true,
	}

	routes := []panelstore.Route{childWS, childSilo, bond, flow}
	files, err := RenderExit(exit, routes, []panelstore.Node{relay, exit},
		RenderOptions{PanelURL: "https://panel.example.com"})
	if err != nil {
		t.Fatalf("render exit: %v", err)
	}
	m := fileMap(files)

	namespaces := map[int64]map[string]string{}
	for _, parent := range []panelstore.Route{bond, flow} {
		name := fmt.Sprintf("configs/route-%d.json", parent.ID)
		file, ok := m[name]
		if !ok {
			t.Fatalf("missing %s in %v", name, keysOf(m))
		}
		var settings app.Settings
		if err := json.Unmarshal(file.Data, &settings); err != nil {
			t.Fatalf("decode %s: %v", name, err)
		}
		var payload struct {
			Strategy   string `json:"strategy"`
			Transports []struct {
				Type      string          `json:"type"`
				Transport json.RawMessage `json:"transport"`
			} `json:"transports"`
		}
		if err := json.Unmarshal(settings.Transport, &payload); err != nil {
			t.Fatalf("decode %s transport: %v", name, err)
		}
		if len(payload.Transports) != 2 {
			t.Fatalf("%s subflows = %d, want 2", name, len(payload.Transports))
		}
		namespaces[parent.ID] = make(map[string]string, len(payload.Transports))
		for _, sf := range payload.Transports {
			var raw map[string]any
			if err := json.Unmarshal(sf.Transport, &raw); err != nil {
				t.Fatalf("decode %s %s transport: %v", name, sf.Type, err)
			}
			switch sf.Type {
			case TransportRawWS:
				namespaces[parent.ID]["raw_ws"], _ = raw["room"].(string)
			case TransportSilo:
				namespaces[parent.ID]["silo"], _ = raw["tunnel_id"].(string)
			}
		}
	}

	want := func(parent int64) (string, string) {
		return fmt.Sprintf("route-%d-%d", parent, childWS.ID),
			fmt.Sprintf("route-%d-%d", parent, childSilo.ID)
	}
	for _, parent := range []panelstore.Route{bond, flow} {
		wantRoom, wantTunnel := want(parent.ID)
		if got := namespaces[parent.ID]["raw_ws"]; got != wantRoom {
			t.Fatalf("parent %d raw_ws room = %q, want %q", parent.ID, got, wantRoom)
		}
		if got := namespaces[parent.ID]["silo"]; got != wantTunnel {
			t.Fatalf("parent %d silo tunnel_id = %q, want %q", parent.ID, got, wantTunnel)
		}
	}
	if namespaces[bond.ID]["raw_ws"] == namespaces[flow.ID]["raw_ws"] ||
		namespaces[bond.ID]["silo"] == namespaces[flow.ID]["silo"] {
		t.Fatalf("bond and flowmux share a namespace: %+v", namespaces)
	}

	var rawSingle app.Settings
	if err := json.Unmarshal(m["configs/route-7.json"].Data, &rawSingle); err != nil {
		t.Fatal(err)
	}
	var singleRaw map[string]any
	if err := json.Unmarshal(rawSingle.Transport, &singleRaw); err != nil {
		t.Fatal(err)
	}
	if singleRaw["room"] != fmt.Sprintf("route-%d", childWS.ID) {
		t.Fatalf("standalone raw_ws room = %v, want route-%d", singleRaw["room"], childWS.ID)
	}
}
