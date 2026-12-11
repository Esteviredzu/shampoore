package mobile

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/multipipe/status"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
)

type statusMux struct {
	fakeMux
	snap status.Snapshot
}

func (m *statusMux) MultipipeStatus() status.Snapshot { return m.snap }

func installStatusMux(t *testing.T, mux multiplexing.StreamMultiplexer) {
	t.Helper()
	t.Cleanup(func() {
		StopClient()
		cancelPendingNetworkChange()
		networkChangeDebounce = 0
		networkChangeStartupGrace = 0

		stateMu.Lock()
		state = StateIdle
		stateMessage = ""
		cancel = nil
		done = nil
		currentRuntime = nil
		currentMuxDone = nil
		sessionGen = 0
		stateListener = nil
		tunnelHealth = HealthStatus{}
		healthError = false
		healthCtl = nil
		stateMu.Unlock()

		statsMu.Lock()
		currentMux = nil
		statsAgg = nil
		statsJSONCache.Invalidate()
		multipipeStatusJSON.Invalidate()
		statsMu.Unlock()

		singleTransportName.Store("")
	})
	statsMu.Lock()
	currentMux = mux
	statsAgg = nil
	statsJSONCache.Invalidate()
	multipipeStatusJSON.Invalidate()
	statsMu.Unlock()
}

func decodeStatus(t *testing.T, raw string) status.Snapshot {
	t.Helper()
	var snap status.Snapshot
	if err := json.Unmarshal([]byte(raw), &snap); err != nil {
		t.Fatalf("decode status %q: %v", raw, err)
	}
	return snap
}

func TestGetMultipipeStatusStopped(t *testing.T) {
	installStatusMux(t, nil)
	snap := decodeStatus(t, GetMultipipeStatus())
	if snap.Mode != status.ModeStopped {
		t.Fatalf("mode = %q, want stopped", snap.Mode)
	}
	if len(snap.Subflows) != 0 {
		t.Fatalf("subflows = %d, want 0", len(snap.Subflows))
	}
}

func TestGetMultipipeStatusBond(t *testing.T) {
	installStatusMux(t, &statusMux{snap: status.Snapshot{
		Mode: status.ModeBond,
		Subflows: []status.Subflow{
			{Name: "raw_ws", State: status.StateReady, RTTMs: 42, TxBps: 1024, RxBps: 2048, TxBytes: 10, RxBytes: 20},
			{Name: "silo", State: status.StateReady, RTTMs: 900},
			{Name: "livekit", State: status.StateDead, LastError: "transport reset"},
			{Name: "jellyfin", State: status.StatePending},
			{Name: "yandex", State: status.StateConnecting},
		},
	}})

	raw := GetMultipipeStatus()
	snap := decodeStatus(t, raw)
	if snap.Mode != status.ModeBond {
		t.Fatalf("mode = %q, want bond", snap.Mode)
	}
	if len(snap.Subflows) != 5 {
		t.Fatalf("subflows = %d, want 5", len(snap.Subflows))
	}
	want := map[string]string{
		"raw_ws":   status.StateReady,
		"silo":     status.StateReady,
		"livekit":  status.StateDead,
		"jellyfin": status.StatePending,
		"yandex":   status.StateConnecting,
	}
	for _, sub := range snap.Subflows {
		if want[sub.Name] != sub.State {
			t.Errorf("%s state = %q, want %q", sub.Name, sub.State, want[sub.Name])
		}
	}
	for _, key := range []string{`"mode"`, `"subflows"`, `"name"`, `"state"`, `"rtt_ms"`, `"tx_bps"`, `"rx_bps"`, `"tx_bytes"`, `"rx_bytes"`, `"last_error"`} {
		if !containsJSONKey(raw, key) {
			t.Errorf("status JSON is missing %s: %s", key, raw)
		}
	}
}

func TestGetMultipipeStatusFlowmux(t *testing.T) {
	installStatusMux(t, &statusMux{snap: status.Snapshot{
		Mode: status.ModeFlowMux,
		Subflows: []status.Subflow{
			{Name: "raw_ws", State: status.StateReady, RTTMs: 120, TxBps: 10240, RxBps: 524288},
		},
	}})
	snap := decodeStatus(t, GetMultipipeStatus())
	if snap.Mode != status.ModeFlowMux {
		t.Fatalf("mode = %q, want flowmux", snap.Mode)
	}
	if len(snap.Subflows) != 1 || snap.Subflows[0].Name != "raw_ws" {
		t.Fatalf("unexpected subflows: %+v", snap.Subflows)
	}
	if snap.Subflows[0].RTTMs != 120 || snap.Subflows[0].RxBps != 524288 {
		t.Fatalf("rates not preserved: %+v", snap.Subflows[0])
	}
}

func TestGetMultipipeStatusSingleReady(t *testing.T) {
	rememberSingleTransport("raw_ws")
	installStatusMux(t, &fakeMux{doneCh: make(chan struct{})})
	snap := decodeStatus(t, GetMultipipeStatus())
	if snap.Mode != status.ModeSingle {
		t.Fatalf("mode = %q, want single", snap.Mode)
	}
	if len(snap.Subflows) != 1 {
		t.Fatalf("subflows = %d, want 1", len(snap.Subflows))
	}
	if snap.Subflows[0].Name != "raw_ws" {
		t.Fatalf("name = %q, want raw_ws", snap.Subflows[0].Name)
	}
	if snap.Subflows[0].State != status.StateReady {
		t.Fatalf("state = %q, want ready", snap.Subflows[0].State)
	}
}

func TestGetMultipipeStatusSingleDead(t *testing.T) {
	rememberSingleTransport("silo")
	closed := make(chan struct{})
	close(closed)
	installStatusMux(t, &fakeMux{doneCh: closed})
	snap := decodeStatus(t, GetMultipipeStatus())
	if snap.Mode != status.ModeSingle {
		t.Fatalf("mode = %q, want single", snap.Mode)
	}
	if len(snap.Subflows) != 1 {
		t.Fatalf("subflows = %d, want 1", len(snap.Subflows))
	}
	if snap.Subflows[0].State != status.StateDead {
		t.Fatalf("state = %q, want dead", snap.Subflows[0].State)
	}
	if snap.Subflows[0].LastError == "" {
		t.Fatal("dead single transport must carry last_error")
	}
}

func TestGetMultipipeStatusSingleDefaults(t *testing.T) {
	rememberSingleTransport("")
	installStatusMux(t, &fakeMux{doneCh: make(chan struct{})})
	snap := decodeStatus(t, GetMultipipeStatus())
	if snap.Mode != status.ModeSingle || len(snap.Subflows) != 1 {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
	if snap.Subflows[0].Name != "transport" {
		t.Fatalf("default name = %q, want transport", snap.Subflows[0].Name)
	}
}

func containsJSONKey(raw, key string) bool {
	return len(raw) > 0 && strings.Contains(raw, key)
}

func TestGetMultipipeStatusBondAllLiveTubesAreReady(t *testing.T) {
	installStatusMux(t, &statusMux{snap: status.Snapshot{
		Mode: status.ModeBond,
		Subflows: []status.Subflow{
			{Name: "raw_ws", State: status.StateReady, RTTMs: 40, TxBps: 1 << 20, RxBps: 4 << 20},
			{Name: "jellyfin", State: status.StateReady, RTTMs: 120},
			{Name: "livekit", State: status.StateReady, RTTMs: 180},
			{Name: "silo", State: status.StateReady, RTTMs: 900},
		},
	}})

	raw := GetMultipipeStatus()
	snap := decodeStatus(t, raw)
	if snap.Mode != status.ModeBond {
		t.Fatalf("mode = %q, want bond", snap.Mode)
	}
	if len(snap.Subflows) != 4 {
		t.Fatalf("subflows = %d, want 4", len(snap.Subflows))
	}
	for _, sub := range snap.Subflows {
		if sub.State != status.StateReady {
			t.Errorf("%s (rtt=%dms) state = %q, want ready: a slower tube is still a working tube",
				sub.Name, sub.RTTMs, sub.State)
		}
	}
}

func TestGetMultipipeStatusReportsEngine(t *testing.T) {
	installStatusMux(t, &statusMux{snap: status.Snapshot{
		Mode: status.ModeBond,
		Subflows: []status.Subflow{
			{Name: "raw_ws", State: status.StateReady},
			{Name: "jellyfin", State: status.StateReady},
			{Name: "silo", State: status.StateReady},
			{Name: "livekit", State: status.StateReady},
			{Name: "yandex", State: status.StateReady},
			{Name: "yandex_telemost_raw", State: status.StateReady},
			{Name: "not-a-transport", State: status.StateReady},
		},
	}})

	raw := GetMultipipeStatus()
	if !containsJSONKey(raw, `"engine"`) {
		t.Fatalf("status JSON has no engine field: %s", raw)
	}
	snap := decodeStatus(t, raw)
	want := map[string]string{
		"raw_ws":              "Secure WebSocket",
		"jellyfin":            "Secure HTTPS stream",
		"silo":                "Secure object storage",
		"livekit":             "WebRTC datachannel",
		"yandex":              "Collaborative board",
		"yandex_telemost_raw": "Conference media",
		"not-a-transport":     "",
	}
	for _, sub := range snap.Subflows {
		if got := want[sub.Name]; sub.Engine != got {
			t.Errorf("%s engine = %q, want %q", sub.Name, sub.Engine, got)
		}
	}
}

func TestGetMultipipeStatusSingleReportsEngine(t *testing.T) {
	rememberSingleTransport("jellyfin")
	installStatusMux(t, &fakeMux{doneCh: make(chan struct{})})
	snap := decodeStatus(t, GetMultipipeStatus())
	if snap.Mode != status.ModeSingle || len(snap.Subflows) != 1 {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
	if got := snap.Subflows[0].Engine; got != "Secure HTTPS stream" {
		t.Fatalf("single engine = %q, want %q", got, "Secure HTTPS stream")
	}
}
