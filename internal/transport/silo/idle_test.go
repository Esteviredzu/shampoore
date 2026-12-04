package silo

import (
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
)

func TestPollDelayStretchesWithProfile(t *testing.T) {
	prev := idle.Current()
	ctl := idle.NewWithOptions(idle.Options{})
	idle.Install(ctl)
	t.Cleanup(func() { idle.Install(prev) })

	base := 800 * time.Millisecond
	if got := pollDelayFor(base); got != base {
		t.Fatalf("active poll = %s, want %s", got, base)
	}

	ctl.SetScreenOff(true)
	if got := pollDelayFor(base); got < deepIdlePollDelay {
		t.Fatalf("deep poll = %s, want >= %s", got, deepIdlePollDelay)
	}
	if got := rescanEvery(); got != deepIdleRescan {
		t.Fatalf("deep rescan = %s, want %s", got, deepIdleRescan)
	}
	if got := deleteEvery(); got != idleDeleteInterval {
		t.Fatalf("deep delete = %s, want %s", got, idleDeleteInterval)
	}
}

func TestPollDelayNeverShortensAConfiguredInterval(t *testing.T) {
	prev := idle.Current()
	ctl := idle.NewWithOptions(idle.Options{})
	idle.Install(ctl)
	t.Cleanup(func() { idle.Install(prev) })

	configured := 5 * time.Second
	ctl.SetScreenOff(true)
	if got := pollDelayFor(configured); got < configured {
		t.Fatalf("deep poll = %s, shortened the configured %s", got, configured)
	}
}
