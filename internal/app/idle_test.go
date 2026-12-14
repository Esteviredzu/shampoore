package app

import (
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

func TestRuntimeOwnsIdleController(t *testing.T) {
	rt := NewRuntime(nil, nil, nil, nil)
	if rt.Idle == nil {
		t.Fatal("NewRuntime did not create an idle controller")
	}
	if rt.IdleState() != idle.Active.String() {
		t.Fatalf("fresh runtime idle = %q", rt.IdleState())
	}

	rt.SetIdleTelemetry(nil, nil)
	rt.SetIdleSampling(t.Context())
	rt.StopIdleSampling()

	rt.Idle.SetScreenOff(true)
	if rt.Idle.State() != idle.DeepIdle {
		t.Fatalf("controller state = %s", rt.Idle.State())
	}
	if rt.IdleState() != idle.DeepIdle.String() {
		t.Fatalf("runtime idle = %q", rt.IdleState())
	}
}

func TestIdleStatsJSONContract(t *testing.T) {
	rt := NewRuntime(nil, nil, nil, nil)
	rt.Idle.SetScreenOff(true)

	stats := rt.IdleStats()
	if stats.State != idle.DeepIdle.String() {
		t.Fatalf("state = %q, want %q", stats.State, idle.DeepIdle)
	}
	if !stats.ScreenOff {
		t.Fatal("screen_off = false after SetScreenOff(true)")
	}
	if stats.IdleFor == "" {
		t.Fatal("idle_for must be populated")
	}

	data, err := json.Marshal(stats)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	for _, key := range []string{"idle_state", "idle_for", "screen_off"} {
		if _, ok := decoded[key]; !ok {
			t.Fatalf("JSON payload is missing %q: %s", key, data)
		}
	}
}

type idleTestMux struct {
	streams int
	bytes   atomic.Int64
}

func (m *idleTestMux) ActiveStreams() int { return m.streams }
func (m *idleTestMux) QueuedBytes() int64 { return 0 }

func (m *idleTestMux) layers() []transport.Layer {
	return []transport.Layer{{Kind: "mux", Snapshot: transport.Snapshot{UsefulRecv: m.bytes.Load()}}}
}

func TestIdleSamplerForgetsSilentStreams(t *testing.T) {
	restoreWindow := idleStreamActivityWindow
	idleStreamActivityWindow = 2 * time.Second
	t.Cleanup(func() { idleStreamActivityWindow = restoreWindow })

	mux := &idleTestMux{streams: 3}
	rt := NewRuntime(nil, nil, nil, nil)
	rt.Idle = idle.NewWithOptions(idle.Options{IdleAfter: 200 * time.Millisecond, DrainFor: 100 * time.Millisecond})
	rt.SetIdleTelemetry(mux.layers, mux)
	rt.SetIdleSampling(t.Context())
	t.Cleanup(rt.StopIdleSampling)

	mux.bytes.Add(4096)
	waitForState(t, rt.Idle, idle.Active)

	deadline := time.Now().Add(5 * time.Second)
	for rt.Idle.State() == idle.Active {
		if time.Now().After(deadline) {
			t.Fatalf("controller still %s with %d silent streams", rt.Idle.State(), mux.streams)
		}
		time.Sleep(50 * time.Millisecond)
	}

	mux.bytes.Add(4096)
	waitForState(t, rt.Idle, idle.Active)
}

func waitForState(t *testing.T, ctl *idle.Controller, want idle.State) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for ctl.State() != want {
		if time.Now().After(deadline) {
			t.Fatalf("controller state = %s, want %s", ctl.State(), want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
