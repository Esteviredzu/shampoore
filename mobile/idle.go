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
	prev := ctl.State()
	ctl.SetScreenOff(!on)
	if on {
		ctl.Poke()
		if prev != idle.Active {
			requestHealthProbe()
		}
	}
}

func NotifyUserActivity() {
	screenInteractive.Store(true)
	ctl := currentIdle()
	if ctl == nil {
		return
	}
	prev := ctl.State()
	ctl.Poke()
	ctl.SetScreenOff(false)
	if prev != idle.Active {
		requestHealthProbe()
	}
}

func requestHealthProbe() {
	stateMu.Lock()
	ctl := healthCtl
	stateMu.Unlock()
	if ctl != nil {
		ctl.trigger(healthTrigger{})
	}
}

func IdleState() string {
	return currentIdle().State().String()
}
