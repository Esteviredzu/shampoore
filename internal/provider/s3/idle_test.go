package s3

import (
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
)

func newIdlePipe(ctl *idle.Controller) *Pipe {
	cfg := testConfig("bucket")
	p := &Pipe{cfg: cfg, profile: testProfile()}
	p.SetIdleController(ctl)
	return p
}

func TestPollDelayStretchesWithProfile(t *testing.T) {
	ctl := idle.NewWithOptions(idle.Options{})
	p := newIdlePipe(ctl)

	base := 800 * time.Millisecond
	if got := p.pollDelayFor(base); got != base {
		t.Fatalf("active poll = %s, want %s", got, base)
	}

	ctl.SetScreenOff(true)
	if got := p.pollDelayFor(base); got < deepIdlePollDelay {
		t.Fatalf("deep poll = %s, want >= %s", got, deepIdlePollDelay)
	}
	if got := p.rescanEvery(); got != deepIdleRescan {
		t.Fatalf("deep rescan = %s, want %s", got, deepIdleRescan)
	}
	if got := p.deleteEvery(); got != idleDeleteInterval {
		t.Fatalf("deep delete = %s, want %s", got, idleDeleteInterval)
	}
}

func TestPollDelayNeverShortensAConfiguredInterval(t *testing.T) {
	ctl := idle.NewWithOptions(idle.Options{})
	p := newIdlePipe(ctl)

	configured := 5 * time.Second
	ctl.SetScreenOff(true)
	if got := p.pollDelayFor(configured); got < configured {
		t.Fatalf("deep poll = %s, shortened the configured %s", got, configured)
	}
}

func TestPerSessionIdleControllersAreIsolated(t *testing.T) {
	busy := idle.NewWithOptions(idle.Options{})
	quiet := idle.NewWithOptions(idle.Options{})
	quiet.SetScreenOff(true)

	pBusy := newIdlePipe(busy)
	pQuiet := newIdlePipe(quiet)

	if got := pBusy.pollDelayFor(0); got != 0 {
		t.Fatalf("active pipe poll delay = %s, want 0", got)
	}
	if got := pQuiet.pollDelayFor(0); got < deepIdlePollDelay {
		t.Fatalf("idle pipe poll delay = %s, want >= %s", got, deepIdlePollDelay)
	}

	busy.SetScreenOff(false)
	if got := pQuiet.pollDelayFor(0); got < deepIdlePollDelay {
		t.Fatalf("second pipe changed the first pipe's idle state: %s", got)
	}
}

func TestIdleControllerDefaultsToProcessWide(t *testing.T) {
	p := newIdlePipe(nil)
	p.idleCtl.Store(nil)
	prev := idle.Current()
	ctl := idle.NewWithOptions(idle.Options{})
	idle.Install(ctl)
	t.Cleanup(func() { idle.Install(prev) })

	ctl.SetScreenOff(true)
	if got := p.pollDelayFor(0); got < deepIdlePollDelay {
		t.Fatalf("fallback poll delay = %s, want >= %s", got, deepIdlePollDelay)
	}
}
