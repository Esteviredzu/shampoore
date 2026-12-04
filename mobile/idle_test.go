package mobile

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
)

func TestScreenInteractiveDrivesDeepIdle(t *testing.T) {
	prev := idle.Current()
	ctl := idle.NewWithOptions(idle.Options{})
	idle.Install(ctl)
	sessionIdle.Store(ctl)
	t.Cleanup(func() {
		sessionIdle.Store(nil)
		idle.Install(prev)
		screenInteractive.Store(true)
	})

	SetScreenInteractive(false)
	if got := ctl.State(); got != idle.DeepIdle {
		t.Fatalf("screen off state = %s, want deep_idle", got)
	}

	NotifyUserActivity()
	if got := ctl.State(); got != idle.Active {
		t.Fatalf("after user activity = %s, want active", got)
	}

	SetScreenInteractive(true)
	if got := ctl.State(); got != idle.Active {
		t.Fatalf("screen on state = %s, want active", got)
	}
}

func TestDownloadSurvivesScreenOff(t *testing.T) {
	prev := idle.Current()
	ctl := idle.NewWithOptions(idle.Options{})
	idle.Install(ctl)
	sessionIdle.Store(ctl)
	t.Cleanup(func() {
		sessionIdle.Store(nil)
		idle.Install(prev)
		screenInteractive.Store(true)
	})

	ctl.SetDownloading(true)
	SetScreenInteractive(false)
	if got := ctl.State(); got != idle.Active {
		t.Fatalf("downloading with screen off = %s, want active", got)
	}

	ctl.Tick()
	time.Sleep(2 * time.Millisecond)
	if got := ctl.State(); got != idle.Active {
		t.Fatalf("download state = %s", got)
	}

	ctl.SetDownloading(false)
	if got := ctl.State(); got != idle.DeepIdle {
		t.Fatalf("after download = %s, want deep_idle", got)
	}
}

func TestIdleStateString(t *testing.T) {
	prev := idle.Current()
	ctl := idle.NewWithOptions(idle.Options{})
	idle.Install(ctl)
	sessionIdle.Store(ctl)
	t.Cleanup(func() {
		sessionIdle.Store(nil)
		idle.Install(prev)
		screenInteractive.Store(true)
	})

	if got := IdleState(); got != idle.Active.String() {
		t.Fatalf("IdleState = %q", got)
	}
	SetScreenInteractive(false)
	if got := IdleState(); got != idle.DeepIdle.String() {
		t.Fatalf("IdleState = %q", got)
	}
}

func TestGetStatsIncludesIdleFields(t *testing.T) {
	prev := idle.Current()
	ctl := idle.NewWithOptions(idle.Options{})
	idle.Install(ctl)
	sessionIdle.Store(ctl)
	t.Cleanup(func() {
		sessionIdle.Store(nil)
		idle.Install(prev)
		screenInteractive.Store(true)
	})

	stateMu.Lock()
	currentRuntime = nil
	stateMu.Unlock()

	SetScreenInteractive(false)

	var payload map[string]any
	if err := json.Unmarshal([]byte(GetStats()), &payload); err != nil {
		t.Fatalf("GetStats is not valid JSON: %v", err)
	}
	if payload["idle_state"] != idle.DeepIdle.String() {
		t.Fatalf("idle_state = %v, want %q", payload["idle_state"], idle.DeepIdle)
	}
	if _, ok := payload["idle_for"]; !ok {
		t.Fatal("GetStats is missing idle_for")
	}
	if payload["screen_off"] != true {
		t.Fatalf("screen_off = %v, want true", payload["screen_off"])
	}
}
