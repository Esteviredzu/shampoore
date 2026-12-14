package routeplan

import (
	"testing"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
	_ "github.com/Esteviredzu/shampoore/internal/transport/all"
)

func TestRelayInstancesUseUniqueServicesAndPorts(t *testing.T) {
	relay := panelstore.Node{ID: 1, Name: "relay", IsRelay: true}
	exit := panelstore.Node{ID: 2, Name: "exit", IsExit: true}
	nodes := []panelstore.Node{relay, exit}
	routes := []panelstore.Route{
		{ID: 10, Name: "raw-a", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "raw_ws",
			Transport: []byte(`{"server_url":"wss://ws-a.example.com","password":"a","raw_ws_password":"a"}`), Enabled: true},
		{ID: 11, Name: "raw-b", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "raw_ws",
			Transport: []byte(`{"server_url":"wss://ws-b.example.com","password":"b","raw_ws_password":"b"}`), Enabled: true},
		{ID: 12, Name: "silo", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "silo",
			Transport: []byte(`{"endpoint":"s3.example.com"}`), Enabled: true},
		{ID: 13, Name: "jellyfin", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "jellyfin",
			Transport: []byte(`{"url":"https://media.example.com","secret":"jf"}`), Enabled: true},
		{ID: 14, Name: "livekit", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "livekit",
			Transport: []byte(`{"signal_url":"wss://lk.example.com","room":"r"}`), Enabled: true},
	}
	instances, err := RelayInstances(relay, routes, nodes, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(instances) != len(routes) {
		t.Fatalf("instances = %d, want %d", len(instances), len(routes))
	}
	byRoute := map[int64]RelayInstance{}
	for _, instance := range instances {
		if _, exists := byRoute[instance.RouteID]; exists {
			t.Fatalf("duplicate instance for route %d", instance.RouteID)
		}
		byRoute[instance.RouteID] = instance
	}
	if got := byRoute[10]; got.ServiceName != "relay-route-10" || got.Ports[0] != 8787 {
		t.Fatalf("first raw_ws instance = %+v", got)
	}
	if got := byRoute[11]; got.ServiceName != "relay-route-11" || got.Ports[0] != 8788 {
		t.Fatalf("second raw_ws instance = %+v", got)
	}
	if got := byRoute[12]; got.ServiceName != "relay-route-12" || got.Ports[0] != 9000 {
		t.Fatalf("silo instance = %+v", got)
	}
	if got := byRoute[13]; len(got.Ports) != 2 || got.Ports[0] != 8096 || got.Ports[1] != 8097 {
		t.Fatalf("jellyfin instance = %+v", got)
	}
	if got := byRoute[13]; got.SignalHostPort() != 8097 {
		t.Fatalf("jellyfin signal port = %d, want broker 8097", got.SignalHostPort())
	}
	if got := byRoute[14]; len(got.Ports) != 4 || got.Ports[0] != 7880 || got.Ports[1] != 7881 || got.Ports[2] != 7882 || got.Ports[3] != 5349 {
		t.Fatalf("livekit instance = %+v", got)
	}
}

func TestRelayInstancesSkipMultiAssembledFromSubRoutes(t *testing.T) {
	relay := panelstore.Node{ID: 1, Name: "relay", IsRelay: true}
	exit := panelstore.Node{ID: 2, Name: "exit", IsExit: true}
	nodes := []panelstore.Node{relay, exit}
	childWS := panelstore.Route{
		ID: 10, Name: "raw-a", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "raw_ws",
		Transport: []byte(`{"server_url":"wss://ws-a.example.com","password":"a","raw_ws_password":"a"}`), Enabled: true,
	}
	childSilo := panelstore.Route{
		ID: 12, Name: "silo", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "silo",
		Transport: []byte(`{"endpoint":"s3.example.com"}`), Enabled: true,
	}
	multi := panelstore.Route{
		ID: 20, Name: "multi", ExitNodeID: exit.ID, TransportType: "multi", MultiStrategy: "bond",
		SubRouteIDs: []int64{childWS.ID, childSilo.ID}, Enabled: true,

		Transports: []panelstore.RouteSubflow{{Type: "raw_ws", RelayNodeID: relay.ID,
			Transport: []byte(`{"server_url":"wss://ws-a.example.com","password":"a","raw_ws_password":"a"}`)}},
	}
	legacy := panelstore.Route{
		ID: 21, Name: "legacy-multi", ExitNodeID: exit.ID, TransportType: "multi", MultiStrategy: "flowmux",
		Transports: []panelstore.RouteSubflow{{Type: "raw_ws", RelayNodeID: relay.ID,
			Transport: []byte(`{"server_url":"wss://ws-legacy.example.com","password":"c","raw_ws_password":"c"}`)}}, Enabled: true,
	}
	instances, err := RelayInstances(relay, []panelstore.Route{childWS, childSilo, multi, legacy}, nodes, false)
	if err != nil {
		t.Fatal(err)
	}
	byRoute := map[int64]RelayInstance{}
	for _, instance := range instances {
		byRoute[instance.RouteID] = instance
	}
	if _, ok := byRoute[multi.ID]; ok {
		t.Fatalf("multi %d must reuse child relay services, got instance %+v", multi.ID, byRoute[multi.ID])
	}
	if got, ok := byRoute[childWS.ID]; !ok || got.ServiceName != "relay-route-10" {
		t.Fatalf("child raw_ws instance = %+v", got)
	}
	if got, ok := byRoute[childSilo.ID]; !ok || got.ServiceName != "relay-route-12" {
		t.Fatalf("child silo instance = %+v", got)
	}
	if got, ok := byRoute[legacy.ID]; !ok || got.ServiceName != "relay-route-21-0" {
		t.Fatalf("legacy multi instance = %+v", got)
	}
}

func TestRelayInstancesSharedByBondAndFlowMuxAreNotDuplicated(t *testing.T) {
	relay := panelstore.Node{ID: 1, Name: "relay", IsRelay: true}
	exit := panelstore.Node{ID: 2, Name: "exit", IsExit: true}
	nodes := []panelstore.Node{relay, exit}
	childWS := panelstore.Route{
		ID: 10, Name: "raw-a", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "raw_ws",
		Transport: []byte(`{"server_url":"wss://ws-a.example.com","password":"a","raw_ws_password":"a"}`), Enabled: true,
	}
	childSilo := panelstore.Route{
		ID: 12, Name: "silo", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "silo",
		Transport: []byte(`{"endpoint":"s3.example.com"}`), Enabled: true,
	}
	bond := panelstore.Route{
		ID: 20, Name: "bond", ExitNodeID: exit.ID, TransportType: "multi", MultiStrategy: "bond",
		SubRouteIDs: []int64{childWS.ID, childSilo.ID}, Enabled: true,
	}
	flow := panelstore.Route{
		ID: 21, Name: "flowmux", ExitNodeID: exit.ID, TransportType: "multi", MultiStrategy: "flowmux",
		SubRouteIDs: []int64{childWS.ID, childSilo.ID}, Enabled: true,
	}

	instances, err := RelayInstances(relay, []panelstore.Route{childWS, childSilo, bond, flow}, nodes, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(instances) != 2 {
		t.Fatalf("instances = %+v, want one per child route", instances)
	}
	for _, instance := range instances {
		if instance.RouteID == bond.ID || instance.RouteID == flow.ID {
			t.Fatalf("multi parent %d duplicated a relay instance: %+v", instance.RouteID, instance)
		}
	}
}

func TestMultiParentsListsEveryParentOfSharedChild(t *testing.T) {
	child := panelstore.Route{ID: 10, Name: "child", Enabled: true}
	bond := panelstore.Route{ID: 20, Name: "bond", TransportType: "multi", Enabled: true,
		SubRouteIDs: []int64{child.ID, 11}}
	flow := panelstore.Route{ID: 21, Name: "flowmux", TransportType: "multi", Enabled: true,
		SubRouteIDs: []int64{child.ID, 12}}
	parents := MultiParents([]panelstore.Route{child, bond, flow})
	if got := parents[child.ID]; len(got) != 2 {
		t.Fatalf("multi parents = %+v, want bond and flowmux", got)
	}
}

func TestLiveKitTURNPortsArePinnedToIANA(t *testing.T) {
	relay := panelstore.Node{ID: 1, Name: "relay", IsRelay: true}
	exit := panelstore.Node{ID: 2, Name: "exit", IsExit: true}
	nodes := []panelstore.Node{relay, exit}
	routes := []panelstore.Route{
		{ID: 14, Name: "livekit-a", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "livekit_datachannel",
			Transport: []byte(`{"signal_url":"wss://lk-a.example.com","room":"r"}`), Enabled: true},
		{ID: 15, Name: "livekit-b", RelayNodeID: relay.ID, ExitNodeID: exit.ID, TransportType: "livekit_datachannel",
			Transport: []byte(`{"signal_url":"wss://lk-b.example.com","room":"r"}`), Enabled: true},
	}
	instances, err := RelayInstances(relay, routes, nodes, false)
	if err != nil {
		t.Fatalf("relay instances: %v", err)
	}
	if len(instances) != 2 {
		t.Fatalf("instances = %d, want 2", len(instances))
	}

	for idx, wantTURN := range []int{5349, 5350} {
		got := instances[idx]
		if len(got.Ports) != 4 {
			t.Fatalf("instance %d ports = %v, want 4 entries", idx, got.Ports)
		}
		if got.Ports[3] != wantTURN {
			t.Fatalf("instance %d TURN/TLS port = %d, want %d (ports=%v)",
				idx, got.Ports[3], wantTURN, got.Ports)
		}

		if got.Ports[1] < 7881 || got.Ports[2] < 7882 {
			t.Fatalf("instance %d RTC ports were displaced: %v", idx, got.Ports)
		}
	}
}
