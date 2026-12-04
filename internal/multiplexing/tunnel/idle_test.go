package tunnel

import (
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
)

func TestIdleProfilesStretchTunnelTimers(t *testing.T) {
	prev := idle.Current()
	ctl := idle.NewWithOptions(idle.Options{})
	idle.Install(ctl)
	t.Cleanup(func() { idle.Install(prev) })

	m := New(newFakeTransport(), testLogger{}, Config{})

	if got := m.pingInterval(); got != defaultPingInterval {
		t.Fatalf("active ping = %s, want %s", got, defaultPingInterval)
	}
	if got := m.flushDelay(); got < 20*time.Millisecond {
		t.Fatalf("active flush = %s", got)
	}

	ctl.SetScreenOff(true)
	if ctl.State() != idle.DeepIdle {
		t.Fatalf("screen off state = %s", ctl.State())
	}
	if got := m.pingInterval(); got != deepPingInterval {
		t.Fatalf("deep idle ping = %s, want %s", got, deepPingInterval)
	}
	if got := m.pingTimeout(); got != deepPingTimeout {
		t.Fatalf("deep idle ping timeout = %s, want %s", got, deepPingTimeout)
	}
	if got := m.flushDelay(); got != deepFlushInterval {
		t.Fatalf("deep idle flush = %s, want %s", got, deepFlushInterval)
	}
}

func TestIdleDoesNotChangeActiveFlushWindow(t *testing.T) {
	prev := idle.Current()
	ctl := idle.NewWithOptions(idle.Options{})
	idle.Install(ctl)
	t.Cleanup(func() { idle.Install(prev) })

	m := New(newFakeTransport(), testLogger{}, Config{
		FlushInterval: 15 * time.Millisecond,
	})
	if got := m.flushDelay(); got < 15*time.Millisecond || got > 40*time.Millisecond {
		t.Fatalf("active flush = %s, want about 15ms", got)
	}
	if m.idleMode() != idle.Active {
		t.Fatalf("fresh mux mode = %s", m.idleMode())
	}
}

func TestActiveStreamsAndQueuedBytes(t *testing.T) {
	m := New(newFakeTransport(), testLogger{}, Config{})
	if got := m.ActiveStreams(); got != 0 {
		t.Fatalf("empty mux streams = %d", got)
	}
	if got := m.QueuedBytes(); got != 0 {
		t.Fatalf("empty mux queued = %d", got)
	}
}
