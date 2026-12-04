package bond

import (
	"context"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
)

func TestIdleProfilesStretchBondHousekeeping(t *testing.T) {
	prev := idle.Current()
	ctl := idle.NewWithOptions(idle.Options{})
	idle.Install(ctl)
	t.Cleanup(func() { idle.Install(prev) })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bc := newBondConn(ctx, []string{"a"}, []tubeLike{newFakeTube()}, testLogger{}, defaultConnOptions())
	defer func() { _ = bc.Close() }()

	if got := bc.keepaliveEvery(); got != keepaliveInterval {
		t.Fatalf("active keepalive = %s, want %s", got, keepaliveInterval)
	}
	if got := bc.tlpEvery(tlpCheckInterval); got != tlpCheckInterval {
		t.Fatalf("active TLP = %s, want %s", got, tlpCheckInterval)
	}

	ctl.SetScreenOff(true)
	if ctl.State() != idle.DeepIdle {
		t.Fatalf("screen off state = %s", ctl.State())
	}
	if got := bc.keepaliveEvery(); got != deepIdleKeepaliveInterval {
		t.Fatalf("deep keepalive = %s, want %s", got, deepIdleKeepaliveInterval)
	}
	if got := bc.tlpEvery(tlpCheckInterval); got != deepIdleTLPInterval {
		t.Fatalf("deep TLP = %s, want %s", got, deepIdleTLPInterval)
	}
	if got := bc.ackEvery(idleLoopSleep); got != idleLoopSleep {
		t.Fatalf("deep ack = %s, want %s", got, idleLoopSleep)
	}
}

func TestBlackHoleWindowTracksKeepaliveProfile(t *testing.T) {
	active := probeTimeoutFor(keepaliveInterval)
	deep := probeTimeoutFor(deepIdleKeepaliveInterval)
	if deep <= active {
		t.Fatalf("deep probe window %s is not larger than active %s", deep, active)
	}
	if active < 25*time.Second {
		t.Fatalf("active probe window %s below the floor", active)
	}
}

func TestIdleWriteWakesWithoutSampler(t *testing.T) {
	prev := idle.Current()
	ctl := idle.NewWithOptions(idle.Options{})
	idle.Install(ctl)
	t.Cleanup(func() { idle.Install(prev) })

	ctl.SetScreenOff(true)
	if ctl.State() != idle.DeepIdle {
		t.Fatalf("setup state = %s", ctl.State())
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bc := newBondConn(ctx, []string{"a"}, []tubeLike{newFakeTube()}, testLogger{}, defaultConnOptions())
	defer func() { _ = bc.Close() }()

	start := time.Now()
	if _, err := bc.Write([]byte("hello")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Millisecond {
		t.Fatalf("write took %s", elapsed)
	}
	if ctl.State() != idle.Active {
		t.Fatalf("state after write = %s, want active", ctl.State())
	}
}
