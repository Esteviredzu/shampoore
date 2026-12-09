package mobile

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
)

func TestNotifyNetworkChangedCoalescesBurst(t *testing.T) {
	resetMobileState(t)
	networkChangeDebounce = 40 * time.Millisecond
	bundle := &fakeBundle{
		transport: &fakeTransport{},
		provider:  &fakeProvider{},
		mux:       &fakeMux{},
	}
	installFakeBuilder(t, func() *fakeBundle { return bundle })
	startTUNFD = runFakeTUN

	if got := StartClientVPN(testSource, 0, 1500); got != "" {
		t.Fatalf("StartClientVPN returned %q", got)
	}
	t.Cleanup(func() {
		StopClient()
		waitForState(t, StateIdle, 3*time.Second)
	})

	for i := 0; i < 5; i++ {
		NotifyNetworkChanged()
	}

	time.Sleep(200 * time.Millisecond)
	if got := bundle.transport.resetCalls.Load(); got != 1 {
		t.Fatalf("transport received %d resets for one burst, want 1", got)
	}
}

func TestNetworkChangeGraceSuppressesProbeFailures(t *testing.T) {
	resetMobileState(t)
	enableExitHealthProbe(t)
	healthFailureLimit = 1
	healthRetryInitial = 10 * time.Millisecond
	healthNetworkChangeGrace = 500 * time.Millisecond

	var calls atomic.Int32
	exitProbe = func(context.Context, multiplexing.StreamMultiplexer) error {
		calls.Add(1)
		return nil
	}
	startTUNForHealth(t)
	waitForState(t, StateRunning, 2*time.Second)

	exitProbe = func(context.Context, multiplexing.StreamMultiplexer) error {
		calls.Add(1)
		return errors.New("probe failed while reconnecting")
	}
	NotifyNetworkChanged()

	deadline := time.Now().Add(150 * time.Millisecond)
	for time.Now().Before(deadline) {
		if GetState() != StateRunning {
			t.Fatalf("state changed to %q inside the network-change grace", GetState())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if calls.Load() < 2 {
		t.Fatalf("probe was not retried inside the grace window: %d calls", calls.Load())
	}
}

func TestNotifyUserActivityTriggersProbeAfterIdle(t *testing.T) {
	resetMobileState(t)
	enableExitHealthProbe(t)

	var calls atomic.Int32
	exitProbe = func(context.Context, multiplexing.StreamMultiplexer) error {
		calls.Add(1)
		return nil
	}
	startTUNForHealth(t)
	waitForState(t, StateRunning, 2*time.Second)
	waitForProbeCalls(t, &calls, 1, time.Second)

	SetScreenInteractive(false)
	deadline := time.Now().Add(2 * time.Second)
	for IdleState() != "deep_idle" && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if IdleState() != "deep_idle" {
		t.Fatalf("idle state = %q, want deep_idle", IdleState())
	}

	before := calls.Load()
	NotifyUserActivity()
	waitForProbeCalls(t, &calls, before+1, time.Second)
}

func TestRebuildSessionMuxSwapsMultiplexerWithoutTouchTUN(t *testing.T) {
	resetMobileState(t)

	tr := &fakeTransport{}
	rt := app.NewRuntime(tr, &fakeProvider{}, nil, nil)
	rebuilt := &fakeMux{doneCh: make(chan struct{})}
	rt.NewMux = func() multiplexing.StreamMultiplexer { return rebuilt }

	sess := &clientSession{
		ctx:     context.Background(),
		gen:     sessionGen,
		rt:      rt,
		tunMode: false,
		doneCh:  make(chan struct{}),
		fatalCh: make(chan error, 1),
		logger:  nil,
	}
	mux, detach, done, healthDone, err := rebuildSessionMux(sess, errors.New("silent peer"))
	if err != nil {
		t.Fatalf("rebuildSessionMux: %v", err)
	}
	if mux != rebuilt || detach != rebuilt {
		t.Fatalf("rebuilt mux = %p/%p, want %p", mux, detach, rebuilt)
	}
	if done == nil || healthDone != nil {
		t.Fatal("unexpected recovery channels")
	}
	if rebuilt.startCall.Load() == 0 {
		t.Fatal("recovered multiplexer was not started")
	}
	if rt.StreamMux != rebuilt {
		t.Fatal("runtime still references the dead multiplexer")
	}
	statsMu.Lock()
	current := currentMux
	statsMu.Unlock()
	if current != rebuilt {
		t.Fatal("stats still reference the dead multiplexer")
	}
}

func TestNetworkChangeStartupGraceDefersThenApplies(t *testing.T) {
	resetMobileState(t)
	networkChangeStartupGrace = 150 * time.Millisecond
	networkChangeDebounce = 0
	bundle := &fakeBundle{
		transport: &fakeTransport{},
		provider:  &fakeProvider{},
		mux:       &fakeMux{},
	}
	installFakeBuilder(t, func() *fakeBundle { return bundle })
	startTUNFD = runFakeTUN

	if got := StartClientVPN(testSource, 0, 1500); got != "" {
		t.Fatalf("StartClientVPN returned %q", got)
	}
	t.Cleanup(func() {
		StopClient()
		waitForState(t, StateIdle, 3*time.Second)
	})

	NotifyNetworkChanged()
	time.Sleep(60 * time.Millisecond)
	if got := bundle.transport.resetCalls.Load(); got != 0 {
		t.Fatalf("startup callback reset the transport %d times inside the grace", got)
	}

	deadline := time.Now().Add(3 * time.Second)
	for bundle.transport.resetCalls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := bundle.transport.resetCalls.Load(); got != 1 {
		t.Fatalf("transport received %d resets after the grace, want 1", got)
	}
}
