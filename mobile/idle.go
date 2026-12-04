package mobile

import (
	"sync/atomic"

	"github.com/Esteviredzu/shampoore/internal/idle"
)

var screenInteractive atomic.Bool

func init() {
	screenInteractive.Store(true)
}

var sessionIdle atomic.Pointer[idle.Controller]

func currentIdle() *idle.Controller {
	if c := sessionIdle.Load(); c != nil {
		return c
	}
	return idle.Current()
}

func SetScreenInteractive(on bool) {
	screenInteractive.Store(on)
	ctl := currentIdle()
	if ctl == nil {
		return
	}
	ctl.SetScreenOff(!on)
	if on {

		ctl.Poke()
	}
}

func NotifyUserActivity() {
	screenInteractive.Store(true)
	if ctl := currentIdle(); ctl != nil {
		ctl.Poke()
		ctl.SetScreenOff(false)
	}
}

func IdleState() string {
	return currentIdle().State().String()
}
