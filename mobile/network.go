package mobile

import (
	"sync"
	"time"
)

var networkChangeDebounce = 400 * time.Millisecond

var networkChangeStartupGrace = 5 * time.Second

var (
	networkChangeMu    sync.Mutex
	networkChangeTimer *time.Timer
	networkChangeSeq   uint64
)

func NotifyNetworkChanged() {
	stateMu.Lock()
	rt := currentRuntime
	st := state
	gen := sessionGen
	startedAt := sessionStartedAt
	stateMu.Unlock()
	if rt == nil {
		return
	}
	switch st {
	case StateStarting, StateConnecting, StateRunning, StateError:
	default:
		return
	}
	if networkChangeStartupGrace > 0 && !startedAt.IsZero() {
		if within := networkChangeStartupGrace - time.Since(startedAt); within > 0 {

			scheduleNetworkChange(gen, within)
			return
		}
	}
	if networkChangeDebounce <= 0 {
		applyNetworkChange(gen)
		return
	}
	scheduleNetworkChange(gen, networkChangeDebounce)
}

func scheduleNetworkChange(gen uint64, delay time.Duration) {
	if delay <= 0 {
		delay = time.Millisecond
	}

	networkChangeMu.Lock()
	networkChangeSeq++
	seq := networkChangeSeq
	if networkChangeTimer != nil {
		networkChangeTimer.Stop()
	}
	networkChangeTimer = time.AfterFunc(delay, func() {
		networkChangeMu.Lock()
		stale := seq != networkChangeSeq
		if !stale {
			networkChangeTimer = nil
		}
		networkChangeMu.Unlock()
		if stale {
			return
		}
		applyNetworkChange(gen)
	})
	networkChangeMu.Unlock()
}

func applyNetworkChange(gen uint64) {
	stateMu.Lock()
	rt := currentRuntime
	st := state
	ctl := healthCtl
	currentGen := sessionGen
	stateMu.Unlock()
	if rt == nil || gen != currentGen {
		return
	}
	switch st {
	case StateStarting, StateConnecting, StateRunning, StateError:
	default:
		return
	}

	if ic := currentIdle(); ic != nil {
		ic.Poke()
	}
	rt.NotifyNetworkChanged()
	if ctl != nil {
		ctl.trigger(healthTrigger{networkChange: true})
	}
}

func cancelPendingNetworkChange() {
	networkChangeMu.Lock()
	networkChangeSeq++
	if networkChangeTimer != nil {
		networkChangeTimer.Stop()
		networkChangeTimer = nil
	}
	networkChangeMu.Unlock()
}
