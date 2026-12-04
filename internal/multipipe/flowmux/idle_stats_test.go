package flowmux

import (
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

func TestIdleStatsReflectController(t *testing.T) {
	prev := idle.Current()
	ctl := idle.NewWithOptions(idle.Options{})
	idle.Install(ctl)
	t.Cleanup(func() { idle.Install(prev) })

	m, err := New([]transport.Transport{fakeTransport{}}, []string{"a"}, testLogger{}, Config{
		FlushThreshold: 4096,
		FlushInterval:  2 * time.Millisecond,
		SampleInterval: time.Hour,
		StatsTTL:       time.Hour,
		Idle:           ctl,
	})
	if err != nil {
		t.Fatalf("new flowmux: %v", err)
	}

	stats := m.IdleStats()
	if stats.State != idle.Active.String() {
		t.Fatalf("state = %q, want active", stats.State)
	}
	if stats.ScreenOff {
		t.Fatal("screen_off = true on a fresh controller")
	}

	ctl.SetScreenOff(true)
	stats = m.IdleStats()
	if stats.State != idle.DeepIdle.String() {
		t.Fatalf("state after screen off = %q", stats.State)
	}
	if !stats.ScreenOff {
		t.Fatal("screen_off not reported")
	}
	if stats.IdleFor == "" {
		t.Fatal("idle_for is empty")
	}
}
