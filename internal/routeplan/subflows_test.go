package routeplan_test

import (
	"testing"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/routeplan"
)

func TestSubflowsPrefersSubRouteIDs(t *testing.T) {
	child := panelstore.Route{
		ID: 7, Name: "child", ExitNodeID: 2, RelayNodeID: 3,
		TransportType: "raw_ws", Transport: []byte(`{"server_url":"wss://ws.example.com"}`), Enabled: true,
	}
	route := panelstore.Route{
		ID: 9, Name: "multi", TransportType: "multi",
		SubRouteIDs: []int64{child.ID},
		Transports:  []panelstore.RouteSubflow{{Type: "stale", RelayNodeID: 99}},
	}
	got := routeplan.Subflows(route, map[int64]panelstore.Route{child.ID: child})
	if len(got) != 1 {
		t.Fatalf("subflows = %+v, want one child", got)
	}
	if got[0].Type != child.TransportType || got[0].RelayNodeID != child.RelayNodeID {
		t.Fatalf("subflow = %+v, want type=%q relay=%d", got[0], child.TransportType, child.RelayNodeID)
	}
	if string(got[0].Transport) != string(child.Transport) {
		t.Fatalf("subflow transport = %s, want %s", got[0].Transport, child.Transport)
	}

	child.Enabled = false
	if got := routeplan.Subflows(route, map[int64]panelstore.Route{child.ID: child}); len(got) != 0 {
		t.Fatalf("disabled child must be skipped, got %+v", got)
	}
}

func TestSubflowsFallsBackToExplicitTransports(t *testing.T) {
	route := panelstore.Route{
		ID: 9, Name: "legacy-multi", TransportType: "multi",
		Transports: []panelstore.RouteSubflow{{Type: "silo", RelayNodeID: 4}},
	}
	got := routeplan.Subflows(route, nil)
	if len(got) != 1 || got[0].Type != "silo" || got[0].RelayNodeID != 4 {
		t.Fatalf("legacy subflows = %+v", got)
	}
}
