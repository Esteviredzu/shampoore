package app

import (
	"encoding/json"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/idle"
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
