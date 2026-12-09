package yandex

import (
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
)

func TestBoardKeepsLivenessInDeepIdle(t *testing.T) {
	prev := idle.Current()
	ctl := idle.NewWithOptions(idle.Options{})
	idle.Install(ctl)
	t.Cleanup(func() { idle.Install(prev) })

	ctl.SetScreenOff(true)
	if got := idle.CurrentState(); got != idle.DeepIdle {
		t.Fatalf("state = %v, want deep_idle", got)
	}
	if got := boardReadTimeout(); got <= 0 {
		t.Fatalf("deep-idle read timeout = %s, want > 0", got)
	}
	if got := boardHeartbeatDelay(); got < 30*time.Second {
		t.Fatalf("deep-idle heartbeat = %s, want >= 30s", got)
	}
}
