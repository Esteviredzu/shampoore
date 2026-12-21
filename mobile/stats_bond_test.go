package mobile

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/multipipe/status"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type bondTelemetryMux struct {
	fakeMux
	layers []transport.Layer
	snap   status.Snapshot
	ticks  int
}

func (m *bondTelemetryMux) MultipipeStatus() status.Snapshot { return m.snap }

func (m *bondTelemetryMux) WalkLayers() []transport.Layer {

	m.ticks++
	scale := int64(m.ticks)
	out := make([]transport.Layer, 0, len(m.layers))
	for _, l := range m.layers {
		cp := l
		cp.Snapshot.NetworkSent *= scale
		cp.Snapshot.NetworkRecv *= scale
		cp.Snapshot.UsefulSent *= scale
		cp.Snapshot.UsefulRecv *= scale
		out = append(out, cp)
	}
	return out
}

func installStatsMux(t *testing.T, mux multiplexing.StreamMultiplexer, ttl time.Duration) {
	t.Helper()
	installStatusMux(t, mux)
	statsMu.Lock()
	statsAgg = transport.NewStatsAggregatorWithTTL(ttl)
	statsJSONCache.Invalidate()
	statsMu.Unlock()
}

func TestGetStatsBondAggregatesRealtimeRates(t *testing.T) {
	kinds := []string{"sws", "jellyfin", "livekit", "silo"}

	layers := []transport.Layer{{
		Kind: "mux", Type: "bond",
		Snapshot: transport.Snapshot{UsefulSent: 1000, UsefulRecv: 900},
	}}
	for i, kind := range kinds {
		layers = append(layers, transport.Layer{
			Kind: "pipe", Type: kind, Name: kind,
			Snapshot: transport.Snapshot{
				NetworkSent: 400 + int64(i)*10,
				NetworkRecv: 300 + int64(i)*10,
			},
		})
	}
	mux := &bondTelemetryMux{
		layers: layers,
		snap: status.Snapshot{
			Mode: status.ModeBond,
			Subflows: []status.Subflow{
				{Name: "sws", State: status.StateReady, TxBps: 1024, RxBps: 4096},
				{Name: "jellyfin", State: status.StateReady, TxBps: 512, RxBps: 2048},
				{Name: "livekit", State: status.StateReady, TxBps: 256, RxBps: 1024},
				{Name: "silo", State: status.StateReady, TxBps: 128, RxBps: 512},
			},
		},
	}
	installStatsMux(t, mux, time.Nanosecond)

	var first StatsResult
	if err := json.Unmarshal([]byte(GetStats()), &first); err != nil {
		t.Fatalf("first GetStats: %v", err)
	}
	time.Sleep(30 * time.Millisecond)
	statsJSONCache.Invalidate()

	var got StatsResult
	if err := json.Unmarshal([]byte(GetStats()), &got); err != nil {
		t.Fatalf("GetStats is not valid JSON: %v", err)
	}
	if !got.Running {
		t.Fatal("stats report a stopped session")
	}

	if got.Rates.WireSentBPS <= 0 || got.Rates.WireRecvBPS <= 0 {
		t.Fatalf("bond wire rates are not realtime: %+v", got.Rates)
	}
	if got.Rates.UsefulSentBPS <= 0 || got.Rates.UsefulRecvBPS <= 0 {
		t.Fatalf("bond useful rates are not realtime: %+v", got.Rates)
	}
	if got.Rates.Efficiency <= 0 || got.Rates.Efficiency > 1.001 {
		t.Fatalf("bond efficiency = %v, want 0 < e <= 1", got.Rates.Efficiency)
	}
	if got.Overall.UsefulSent <= 0 || got.Overall.UsefulRecv <= 0 {
		t.Fatalf("bond has no useful bytes: %+v", got.Overall)
	}
	if got.Overall.NetworkSent <= 0 || got.Overall.NetworkRecv <= 0 {
		t.Fatalf("bond has no wire bytes: %+v", got.Overall)
	}

	if len(got.Subflows) != len(kinds) {
		t.Fatalf("subflows = %d, want %d: %+v", len(got.Subflows), len(kinds), got.Subflows)
	}
	seen := make(map[string]bool, len(kinds))
	want := make(map[string]bool, len(kinds))
	for _, kind := range kinds {
		want[kind] = true
	}
	for _, sub := range got.Subflows {
		if !want[sub.Name] {
			t.Fatalf("stats subflow %q is not a configured transport kind: %+v", sub.Name, got.Subflows)
		}
		if seen[sub.Name] {
			t.Fatalf("duplicate stats subflow %q", sub.Name)
		}
		seen[sub.Name] = true
		if sub.Rates.WireSentBPS <= 0 && sub.Rates.WireRecvBPS <= 0 && sub.WireSent <= 0 && sub.WireRecv <= 0 {
			t.Fatalf("stats subflow %q reports no wire bytes: %+v", sub.Name, sub)
		}
	}

	var snap status.Snapshot
	if err := json.Unmarshal([]byte(GetMultipipeStatus()), &snap); err != nil {
		t.Fatalf("GetMultipipeStatus: %v", err)
	}
	if snap.Mode != status.ModeBond || len(snap.Subflows) != len(kinds) {
		t.Fatalf("unexpected status snapshot: %+v", snap)
	}
	for _, sub := range snap.Subflows {
		if !want[sub.Name] || sub.Name != status.Canonical(sub.Name) {
			t.Fatalf("status subflow %q is not a canonical transport kind", sub.Name)
		}
	}
}

var _ multiplexing.StreamMultiplexer = (*bondTelemetryMux)(nil)
var _ transport.Telemetry = (*bondTelemetryMux)(nil)

func TestGetStatsReportsEnginePerSubflow(t *testing.T) {
	kinds := map[string]string{
		"sws":      "Shampoore WebSocket (sws)",
		"jellyfin": "Shampoore HTTPS (shttps)",
		"silo":     "Secure object storage",
		"livekit":  "WebRTC datachannel",
	}

	layers := []transport.Layer{{
		Kind: "mux", Type: "bond",
		Snapshot: transport.Snapshot{UsefulSent: 1000, UsefulRecv: 900},
	}}
	snap := status.Snapshot{Mode: status.ModeBond}
	for kind := range kinds {
		layers = append(layers, transport.Layer{
			Kind: "pipe", Type: kind, Name: kind,
			Snapshot: transport.Snapshot{NetworkSent: 400, NetworkRecv: 300},
		})
		snap.Subflows = append(snap.Subflows, status.Subflow{Name: kind, State: status.StateReady})
	}

	installStatsMux(t, &bondTelemetryMux{layers: layers, snap: snap}, time.Nanosecond)

	var got StatsResult
	if err := json.Unmarshal([]byte(GetStats()), &got); err != nil {
		t.Fatalf("GetStats is not valid JSON: %v", err)
	}
	if len(got.Subflows) != len(kinds) {
		t.Fatalf("subflows = %d, want %d: %+v", len(got.Subflows), len(kinds), got.Subflows)
	}
	for _, sub := range got.Subflows {
		want, ok := kinds[sub.Name]
		if !ok {
			t.Fatalf("unexpected stats subflow %q", sub.Name)
		}
		if sub.Engine != want {
			t.Errorf("%s engine = %q, want %q", sub.Name, sub.Engine, want)
		}
	}
}

func TestGetStatsPrefersTheTelemetryEngine(t *testing.T) {
	installStatsMux(t, &bondTelemetryMux{
		layers: []transport.Layer{
			{Kind: "mux", Type: "bond", Snapshot: transport.Snapshot{UsefulSent: 10, UsefulRecv: 10}},

			{Kind: "pipe", Type: "jellyfin", Engine: "custom-engine", Name: "jellyfin",
				Snapshot: transport.Snapshot{NetworkSent: 100, NetworkRecv: 100}},
		},
		snap: status.Snapshot{Mode: status.ModeBond, Subflows: []status.Subflow{
			{Name: "jellyfin", State: status.StateReady},
		}},
	}, time.Nanosecond)

	var got StatsResult
	if err := json.Unmarshal([]byte(GetStats()), &got); err != nil {
		t.Fatalf("GetStats is not valid JSON: %v", err)
	}
	if len(got.Subflows) != 1 {
		t.Fatalf("subflows = %d, want 1", len(got.Subflows))
	}
	if got.Subflows[0].Engine != "custom-engine" {
		t.Fatalf("engine = %q, want the telemetry value", got.Subflows[0].Engine)
	}
}
