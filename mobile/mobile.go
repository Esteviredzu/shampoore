package mobile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/dnsproxy"
	"github.com/Esteviredzu/shampoore/internal/geofilter"
	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/netdial"
	"github.com/Esteviredzu/shampoore/internal/runtime"
	"github.com/Esteviredzu/shampoore/internal/socks5"
	"github.com/Esteviredzu/shampoore/internal/transport"

	_ "github.com/Esteviredzu/shampoore/internal/transport/all/client"
)

const (
	StateIdle       = "idle"
	StateStarting   = "starting"
	StateConnecting = "connecting"
	StateRunning    = "running"
	StateStopping   = "stopping"
	StateError      = "error"
)

type StateListener interface {
	OnStateChanged(state string, message string)
}

var (
	lifecycleMu sync.Mutex
	stateMu     sync.Mutex

	state          = StateIdle
	stateMessage   string
	cancel         context.CancelFunc
	done           chan struct{}
	currentRuntime *app.Runtime
	currentMuxDone <-chan struct{}
	stateListener  StateListener

	sessionGen       uint64
	sessionStartedAt time.Time

	startCancel context.CancelFunc
	startDone   chan struct{}

	tunnelHealth HealthStatus
	healthError  bool
	healthCtl    *healthController
)

var startTUNFD = runtime.StartTUNFD

var stopRequested atomic.Bool

var autoRecoveryMaxAttempts = 3

var (
	autoRecoveryBackoff = []time.Duration{
		time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		30 * time.Second,
	}
	autoRecoveryWindow = 5 * time.Minute
)

func autoRecoveryDelay(attempt int) time.Duration {
	if len(autoRecoveryBackoff) == 0 {
		return 0
	}
	if attempt < 0 {
		attempt = 0
	}
	if attempt >= len(autoRecoveryBackoff) {
		return autoRecoveryBackoff[len(autoRecoveryBackoff)-1]
	}
	return autoRecoveryBackoff[attempt]
}

var (
	statsMu        sync.Mutex
	currentMux     multiplexing.StreamMultiplexer
	statsAgg       *transport.StatsAggregator
	statsJSONCache = transport.NewJSONCache(transport.DefaultStatsCacheTTL)
)

var (
	filterMu     sync.Mutex
	globalFilter *geofilter.Filter
	rulesDirPath string
)

var (
	protectorMu      sync.Mutex
	androidProtector SocketProtector
)

func init() {

	netdial.InstallDefaultTransport()
}

type SocketProtector interface {
	Protect(fd int) bool
}

func SetSocketProtector(p SocketProtector) {
	protectorMu.Lock()
	androidProtector = p
	protectorMu.Unlock()

	if p == nil {
		netdial.SetProtector(nil)
		return
	}
	netdial.SetProtector(func(fd int) bool { return p.Protect(fd) })
}

func ClearSocketProtector() {
	SetSocketProtector(nil)
}

func InitRules(dir string) {
	filterMu.Lock()
	rulesDirPath = dir
	if globalFilter == nil {

		globalFilter = geofilter.NewFilter(geofilter.ActionProxy)
	}
	filter := globalFilter
	filterMu.Unlock()

	if err := filter.LoadDir(dir); err != nil {
		log.Printf("mobile: load rules from %q: %v", dir, err)
	}
}

func GetRules() string {
	filterMu.Lock()
	filter := globalFilter
	filterMu.Unlock()

	if filter == nil {
		return "[]"
	}
	data, err := json.Marshal(filter.Rules())
	if err != nil {
		log.Printf("mobile: marshal rules: %v", err)
		return "[]"
	}
	return string(data)
}

func ReloadRules() string {
	filterMu.Lock()
	filter := globalFilter
	dir := rulesDirPath
	filterMu.Unlock()

	if filter == nil {
		return "[]"
	}
	if dir == "" {
		return GetRules()
	}
	if err := filter.LoadDir(dir); err != nil {
		log.Printf("mobile: reload rules from %q: %v", dir, err)
		return err.Error()
	}
	return GetRules()
}

func SetRuleEnabled(name string, on bool) string {
	filterMu.Lock()
	filter := globalFilter
	filterMu.Unlock()
	if filter == nil {
		return "filter not initialized"
	}
	if err := filter.SetEnabled(name, on); err != nil {
		return err.Error()
	}
	return ""
}

func SetStateListener(listener StateListener) {
	stateMu.Lock()
	stateListener = listener
	st := state
	msg := stateMessage
	stateMu.Unlock()
	if listener != nil {
		listener.OnStateChanged(st, msg)
	}
}

func GetState() string {
	stateMu.Lock()
	defer stateMu.Unlock()
	return state
}

func transitionState(st, msg string) {
	stateMu.Lock()
	state = st
	stateMessage = msg
	if st == StateStarting {
		resetHealthLocked()
	}
	listener := stateListener
	stateMu.Unlock()
	if listener != nil {
		listener.OnStateChanged(st, msg)
	}
}

func setStateIf(current, next, msg string) bool {
	stateMu.Lock()
	if state != current {
		stateMu.Unlock()
		return false
	}
	state = next
	stateMessage = msg
	listener := stateListener
	stateMu.Unlock()
	if listener != nil {
		listener.OnStateChanged(next, msg)
	}
	return true
}

func muxDoneOf(mux multiplexing.StreamMultiplexer) <-chan struct{} {
	if mux == nil {
		return nil
	}
	if d, ok := mux.(interface{ Done() <-chan struct{} }); ok {
		return d.Done()
	}
	return nil
}

func channelClosed(ch <-chan struct{}) bool {
	if ch == nil {
		return false
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func clearDeadSessionLocked() (StateListener, bool) {
	if currentRuntime == nil && cancel == nil && done == nil {
		return nil, false
	}
	currentRuntime = nil
	cancel = nil
	done = nil
	currentMuxDone = nil
	state = StateIdle
	stateMessage = ""
	resetHealthLocked()
	return stateListener, true
}

func StartClient(source string) string {
	return startClient(source, runSocks5, 0, 0)
}

func StartClientVPN(source string, fd int, mtu int) string {
	if fd < 0 {
		return "shampoore: invalid TUN fd"
	}
	if mtu <= 0 {
		mtu = 1500
	}
	return startClient(source, runTUN, fd, mtu)
}

type runMode int

const (
	runSocks5 runMode = iota
	runTUN
)

type clientSession struct {
	ctx        context.Context
	cancel     context.CancelFunc
	gen        uint64
	rt         *app.Runtime
	mux        multiplexing.StreamMultiplexer
	detachMux  multiplexing.StreamMultiplexer
	dnsHandler *dnsproxy.Handler
	muxDone    <-chan struct{}
	healthCtl  *healthController
	tunMode    bool
	tunStopped <-chan struct{}
	fatalCh    chan error
	tunCh      <-chan error
	doneCh     chan struct{}
	logger     logging.ContextLogger
}

func startClient(source string, mode runMode, vpnFD int, vpnMTU int) string {
	return startClientLoad(func() (*app.Settings, error) {
		return app.ParseSource(source)
	}, mode, vpnFD, vpnMTU)
}

func startClientLoad(load func() (*app.Settings, error), mode runMode, vpnFD int, vpnMTU int) string {
	cancelPendingNetworkChange()
	stopRequested.Store(false)
	lifecycleMu.Lock()
	defer lifecycleMu.Unlock()

	stateMu.Lock()
	current := state
	runtimeAlive := currentRuntime != nil
	priorDone := done
	priorMuxDone := currentMuxDone
	stateMu.Unlock()

	if runtimeAlive && (channelClosed(priorDone) || channelClosed(priorMuxDone)) {
		waitDone(priorDone, 10*time.Second)
		stateMu.Lock()
		switch state {
		case StateStarting, StateStopping:
			stateMu.Unlock()
			return "shampoore: client already running"
		}
		listener, cleared := clearDeadSessionLocked()
		current = state
		runtimeAlive = currentRuntime != nil
		stateMu.Unlock()
		if cleared && listener != nil {
			listener.OnStateChanged(StateIdle, "")
		}
	}

	switch current {
	case StateStarting, StateConnecting, StateRunning, StateStopping:
		return "shampoore: client already running"
	case StateError:
		if runtimeAlive {
			return "shampoore: client already running"
		}
	}

	rootCtx, rootCancel := context.WithCancel(context.Background())
	sessionDone := make(chan struct{})
	stateMu.Lock()
	sessionGen++
	gen := sessionGen
	sessionStartedAt = time.Now()
	startCancel = rootCancel
	startDone = sessionDone
	stateMu.Unlock()

	clearStart := func() {
		stateMu.Lock()
		if startCancel != nil {
			startCancel = nil
		}
		if startDone == sessionDone {
			startDone = nil
		}
		stateMu.Unlock()
	}

	transitionState(StateStarting, "")
	sess, err := startLocked(rootCtx, rootCancel, sessionDone, gen, load, mode, vpnFD, vpnMTU)
	if err != nil {
		cancelled := rootCtx.Err() != nil
		sessionIdle.Store(nil)
		clearStart()
		rootCancel()
		if cancelled {

			transitionState(StateIdle, "")
			close(sessionDone)
			return "shampoore: start cancelled"
		}
		transitionState(StateError, err.Error())
		close(sessionDone)
		return "shampoore: " + err.Error()
	}

	probeEnabled := exitHealthProbeOn()
	next := StateRunning
	if sess.tunMode && probeEnabled {
		next = StateConnecting
	}
	if !setStateIf(StateStarting, next, "") {
		clearStart()
		stateMu.Lock()
		msg := stateMessage
		stateMu.Unlock()
		if msg == "" {
			msg = "start aborted"
		}
		sess.cancel()
		go monitorRuntime(sess, nil)
		return "shampoore: " + msg
	}
	clearStart()

	var healthDone <-chan struct{}
	if sess.tunMode && probeEnabled && sess.healthCtl != nil {
		sess.healthCtl.start()
		healthDone = sess.healthCtl.done
	}
	go monitorRuntime(sess, healthDone)
	return ""
}

func startLocked(parent context.Context, rootCancel context.CancelFunc, sessionDone chan struct{}, gen uint64, load func() (*app.Settings, error), mode runMode, vpnFD int, vpnMTU int) (*clientSession, error) {
	if load == nil {
		return nil, errors.New("mobile: config loader is nil")
	}
	s, err := load()
	if err != nil {
		return nil, err
	}
	if s == nil {
		return nil, errors.New("mobile: config is empty")
	}
	lg := logging.New("mobile", app.LogLevel == "debug")

	filterMu.Lock()
	filter := globalFilter
	filterMu.Unlock()

	if parent == nil {
		parent = context.Background()
	}
	ctx, cancelFn := context.WithCancel(parent)

	fatalCh := make(chan error, 1)
	reportFatal := func(err error) {
		select {
		case fatalCh <- err:
		default:
		}
	}

	idleCtl := idle.New()
	idleCtl.SetScreenOff(!screenInteractive.Load())
	sessionIdle.Store(idleCtl)

	rt, mux, err := app.BuildClient(ctx, s, lg,
		app.WithSessionError(func(err error) {
			reportFatal(fmt.Errorf("mobile: tunnel session failed: %w", err))
		}),
		app.WithIdleController(idleCtl),
	)
	if err != nil {
		cancelFn()
		return nil, err
	}
	muxDone := muxDoneOf(mux)
	rememberSingleTransport(s.Type)

	if err := mux.Start(ctx); err != nil {
		cleanupRuntime(gen, rt, mux, nil, nil)
		cancelFn()
		return nil, err
	}
	if err := rt.Start(ctx); err != nil {
		cleanupRuntime(gen, rt, mux, nil, nil)
		cancelFn()
		return nil, err
	}
	if ctx.Err() != nil {
		cleanupRuntime(gen, rt, mux, nil, nil)
		cancelFn()
		return nil, ctx.Err()
	}

	var tunDone <-chan error
	var detachMux multiplexing.StreamMultiplexer
	var dnsHandler *dnsproxy.Handler
	var newHealthCtl *healthController
	tunCh := make(chan error, 1)

	switch mode {
	case runSocks5:
		listen := socks5.NormalizeListen(s.EffectiveAdvanced().String("socks5_listen", "127.0.0.1:1080"))
		srv := socks5.NewLocalServer(listen, mux, lg, app.IPv4Only)
		srv.SetGeoFilter(filter, false)
		go func() {
			if err := srv.ListenAndServe(ctx); err != nil && ctx.Err() == nil {
				select {
				case fatalCh <- fmt.Errorf("mobile: socks5: %w", err):
				default:
				}
			}
		}()

	case runTUN:
		observer := newHealthObserver(healthFailureLimit)
		ctl := newHealthController(ctx, rt, mux)
		observer.attach(ctl)
		tunMux := newHealthMux(mux, observer)
		detachMux = tunMux
		newHealthCtl = ctl

		runtime.AttachMuxForTUN(tunMux)
		runtime.AttachFilterForTUN(filter)

		dnsHandler = runtime.AttachDNSForTUN(filter, tunMux, runtime.DNSSettingsFrom(s))
		stopped, err := startTUNFD(ctx, vpnFD, vpnMTU)
		if err != nil {
			runtime.DetachMuxForTUN(tunMux)
			cleanupRuntime(gen, rt, mux, nil, nil)
			cancelFn()
			return nil, fmt.Errorf("mobile: start TUN: %w", err)
		}
		tunDone = stopped

	default:
		cleanupRuntime(gen, rt, mux, nil, nil)
		cancelFn()
		return nil, fmt.Errorf("mobile: unknown run mode %d", mode)
	}

	statsMu.Lock()
	currentMux = mux
	statsAgg = transport.NewStatsAggregator()
	statsJSONCache.Invalidate()
	multipipeStatusJSON.Invalidate()
	statsMu.Unlock()

	if rootCancel == nil {
		rootCancel = cancelFn
	}
	if sessionDone == nil {
		sessionDone = make(chan struct{})
	}
	stateMu.Lock()
	cancel = rootCancel
	done = sessionDone
	currentRuntime = rt
	currentMuxDone = muxDone
	stateMu.Unlock()

	var tunStopped <-chan struct{}
	if tunDone != nil {
		tunStopped = watchTUN(ctx, tunDone, tunCh)
	}

	return &clientSession{
		ctx:        ctx,
		cancel:     cancelFn,
		gen:        gen,
		rt:         rt,
		mux:        mux,
		detachMux:  detachMux,
		dnsHandler: dnsHandler,
		muxDone:    muxDone,
		healthCtl:  newHealthCtl,
		tunMode:    mode == runTUN,
		tunStopped: tunStopped,
		fatalCh:    fatalCh,
		tunCh:      tunCh,
		doneCh:     sessionDone,
		logger:     lg,
	}, nil
}

func watchTUN(ctx context.Context, tunDone <-chan error, tunCh chan<- error) <-chan struct{} {
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		err, ok := <-tunDone
		if !ok || ctx.Err() != nil {
			return
		}
		if err == nil {
			err = errors.New("mobile: TUN engine stopped unexpectedly")
		}
		select {
		case tunCh <- err:
		default:
		}
	}()
	return stopped
}

func cleanupRuntime(gen uint64, rt *app.Runtime, mux, detachMux multiplexing.StreamMultiplexer, tunStopped <-chan struct{}) {
	if tunStopped != nil {
		select {
		case <-tunStopped:
		case <-time.After(3 * time.Second):
		}
	}

	stopCtx, cancelStop := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelStop()
	if rt != nil {
		if err := rt.Stop(stopCtx); err != nil {
			log.Printf("mobile: stop runtime: %v", err)
		}
	}
	if mux != nil {
		if err := mux.Stop(stopCtx); err != nil {
			log.Printf("mobile: stop mux: %v", err)
		}
	}
	detach := detachMux
	if detach == nil {
		detach = mux
	}
	if detach != nil {
		runtime.DetachMuxForTUN(detach)
	}

	stateMu.Lock()
	currentGen := gen == sessionGen
	stateMu.Unlock()
	if currentGen {
		statsMu.Lock()
		currentMux = nil
		statsAgg = nil
		statsJSONCache.Invalidate()
		multipipeStatusJSON.Invalidate()
		statsMu.Unlock()
	}
}

func monitorRuntime(sess *clientSession, healthDone <-chan struct{}) {
	if sess == nil {
		return
	}
	ctx := sess.ctx
	gen := sess.gen
	rt := sess.rt
	mux := sess.mux
	detachMux := sess.detachMux
	muxDone := sess.muxDone

	var fatalErr error
	recoveries := 0
	recoveryStarted := time.Time{}
loop:
	for {
		fatalErr = nil
		recoverableFailure := false
		select {
		case <-ctx.Done():
			break loop
		case fatalErr = <-sess.fatalCh:
			recoverableFailure = true
		case tunErr := <-sess.tunCh:
			fatalErr = fmt.Errorf("mobile: TUN engine stopped: %w", tunErr)
		case <-muxDone:
			fatalErr = errors.New("mobile: session transport stopped")
			recoverableFailure = true
		}

		if recoverableFailure && sess.tunMode && autoRecoveryMaxAttempts > 0 && !stopRequested.Load() {
			now := time.Now()

			if recoveryStarted.IsZero() || now.Sub(recoveryStarted) >= autoRecoveryWindow {
				recoveryStarted = now
				recoveries = 0
			}
			if recoveries < autoRecoveryMaxAttempts || now.Sub(recoveryStarted) < autoRecoveryWindow {
				if wait := autoRecoveryDelay(recoveries); wait > 0 {
					select {
					case <-ctx.Done():
						break loop
					case <-time.After(wait):
					}
				}
				newMux, newDetach, newDone, newHealthDone, err := rebuildSessionMux(sess, fatalErr)
				if err == nil {
					recoveries++
					mux, detachMux, muxDone, healthDone = newMux, newDetach, newDone, newHealthDone

					select {
					case <-sess.fatalCh:
					default:
					}
					continue
				}
				fatalErr = err
			}
		}
		break
	}

	cleanupRuntime(gen, rt, mux, detachMux, sess.tunStopped)
	runtime.DetachDNSForTUN(sess.dnsHandler)
	if healthDone != nil {
		select {
		case <-healthDone:
		case <-time.After(5 * time.Second):
		}
	}

	stateMu.Lock()
	if gen != sessionGen {

		stateMu.Unlock()
		close(sess.doneCh)
		return
	}
	prev := state
	switch {
	case prev == StateStopping:
		state = StateIdle
		stateMessage = ""
	case fatalErr != nil:
		state = StateError
		stateMessage = fatalErr.Error()
	default:
		state = StateError
		stateMessage = "transport stopped unexpectedly"
	}
	currentRuntime = nil
	currentMuxDone = nil
	cancel = nil
	done = nil
	resetHealthLocked()
	next := state
	msg := stateMessage
	listener := stateListener
	stateMu.Unlock()

	if listener != nil {
		listener.OnStateChanged(next, msg)
	}
	close(sess.doneCh)
}

func rebuildSessionMux(
	sess *clientSession,
	cause error,
) (multiplexing.StreamMultiplexer, multiplexing.StreamMultiplexer, <-chan struct{}, <-chan struct{}, error) {
	if sess == nil || sess.rt == nil || sess.rt.NewMux == nil {
		return nil, nil, nil, nil, errors.New("mobile: multiplexer cannot be rebuilt")
	}
	if sess.logger != nil {
		sess.logger.Warn("mobile: stream session lost, rebuilding multiplexer: ", cause)
	}
	if sess.healthCtl != nil {
		sess.healthCtl.stop()
		sess.healthCtl = nil
	}

	if sess.mux != nil {
		stopCtx, cancelStop := context.WithTimeout(context.Background(), 5*time.Second)
		if err := sess.mux.Stop(stopCtx); err != nil && sess.logger != nil {
			sess.logger.Warn("mobile: stop dead multiplexer: ", err)
		}
		cancelStop()
		sess.mux = nil
	}

	newMux := sess.rt.NewMux()
	if newMux == nil {
		return nil, nil, nil, nil, errors.New("mobile: cannot rebuild multiplexer")
	}
	detach := multiplexing.StreamMultiplexer(newMux)
	var healthCtl *healthController
	if sess.tunMode {
		observer := newHealthObserver(healthFailureLimit)
		healthCtl = newHealthController(sess.ctx, sess.rt, newMux)
		observer.attach(healthCtl)
		detach = newHealthMux(newMux, observer)
	}

	if err := newMux.Start(sess.ctx); err != nil {
		return nil, nil, nil, nil, fmt.Errorf("mobile: rebuild multiplexer: %w", err)
	}
	sess.rt.SetStreamMux(newMux)
	sess.mux = newMux
	sess.detachMux = detach
	sess.muxDone = muxDoneOf(newMux)

	var newHealthDone <-chan struct{}
	if sess.tunMode {
		runtime.AttachMuxForTUN(detach)
		healthCtl.start()
		newHealthDone = healthCtl.done
		sess.healthCtl = healthCtl
	}

	stateMu.Lock()
	if sess.gen == sessionGen {
		currentMuxDone = sess.muxDone
	}
	stateMu.Unlock()

	statsMu.Lock()
	currentMux = newMux
	statsAgg = transport.NewStatsAggregator()
	statsJSONCache.Invalidate()
	multipipeStatusJSON.Invalidate()
	statsMu.Unlock()

	return newMux, detach, sess.muxDone, newHealthDone, nil
}

func waitDone(d chan struct{}, timeout time.Duration) {
	if d == nil {
		return
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-d:
	case <-timer.C:
	}
}

func StopClient() {
	cancelPendingNetworkChange()
	stopRequested.Store(true)

	stateMu.Lock()
	current := state
	if current == StateStarting {
		cancelStart := startCancel
		startFinished := startDone
		stateMu.Unlock()
		if cancelStart != nil {
			cancelStart()
		}
		waitDone(startFinished, 7*time.Second)
		return
	}
	if current == StateStopping {
		d := done
		if d == nil {
			d = startDone
		}
		stateMu.Unlock()
		waitDone(d, 7*time.Second)
		return
	}
	stateMu.Unlock()

	lifecycleMu.Lock()
	defer lifecycleMu.Unlock()

	stateMu.Lock()
	switch state {
	case StateIdle:
		stateMu.Unlock()
		return
	case StateError:
		if currentRuntime == nil && cancel == nil {
			state = StateIdle
			stateMessage = ""
			resetHealthLocked()
			listener := stateListener
			stateMu.Unlock()
			if listener != nil {
				listener.OnStateChanged(StateIdle, "")
			}
			return
		}
	case StateStarting, StateStopping:

		d := done
		if d == nil {
			d = startDone
		}
		stateMu.Unlock()
		waitDone(d, 7*time.Second)
		return
	}

	state = StateStopping
	stateMessage = ""
	cancelFn := cancel
	d := done
	listener := stateListener
	stateMu.Unlock()

	if listener != nil {
		listener.OnStateChanged(StateStopping, "")
	}
	if cancelFn != nil {
		cancelFn()
	}
	waitDone(d, 7*time.Second)
}

func IsRunning() bool {
	stateMu.Lock()
	defer stateMu.Unlock()
	switch state {
	case StateStarting:
		return true
	case StateConnecting, StateRunning:
		return currentRuntime != nil && !channelClosed(done) && !channelClosed(currentMuxDone)
	case StateError:
		return currentRuntime != nil && !channelClosed(done) && !channelClosed(currentMuxDone)
	}
	return false
}

type StatsResult struct {
	Running  bool                     `json:"running"`
	Overall  transport.Snapshot       `json:"overall"`
	Rates    transport.Rates          `json:"rates"`
	Subflows []transport.SubflowStats `json:"subflows,omitempty"`

	IdleState string    `json:"idle_state"`
	IdleFor   string    `json:"idle_for"`
	ScreenOff bool      `json:"screen_off"`
	Idle      *IdleView `json:"idle,omitempty"`
}

type IdleView struct {
	State     string `json:"idle_state"`
	IdleFor   string `json:"idle_for"`
	IdleForMs int64  `json:"idle_for_ms"`
	ScreenOff bool   `json:"screen_off"`
}

func idleStatsView() IdleView {
	stateMu.Lock()
	rt := currentRuntime
	stateMu.Unlock()
	if rt == nil {
		ctl := currentIdle()
		snap := ctl.Snapshot()
		return IdleView{
			State:     snap.State.String(),
			IdleFor:   snap.QuietFor.Round(time.Second).String(),
			IdleForMs: snap.QuietFor.Milliseconds(),
			ScreenOff: snap.ScreenOff,
		}
	}
	s := rt.IdleStats()
	return IdleView{
		State:     s.State,
		IdleFor:   s.IdleFor,
		IdleForMs: s.IdleForMs,
		ScreenOff: s.ScreenOff,
	}
}

func GetStats() string {
	statsMu.Lock()
	mux := currentMux
	agg := statsAgg
	cache := statsJSONCache
	statsMu.Unlock()

	idleView := idleStatsView()
	if mux == nil || agg == nil {
		payload, _ := json.Marshal(map[string]any{
			"running":    false,
			"idle_state": idleView.State,
			"idle_for":   idleView.IdleFor,
			"screen_off": idleView.ScreenOff,
		})
		return string(payload)
	}

	tel, ok := mux.(transport.Telemetry)
	if !ok {
		payload, _ := json.Marshal(map[string]any{
			"running":    true,
			"idle_state": idleView.State,
			"idle_for":   idleView.IdleFor,
			"screen_off": idleView.ScreenOff,
		})
		return string(payload)
	}

	data, err := cache.Get(func() ([]byte, error) {
		stats := agg.Update(tel.WalkLayers())
		for i := range stats.Subflows {
			if stats.Subflows[i].Engine == "" {
				stats.Subflows[i].Engine = engineForTube(stats.Subflows[i].Name)
			}
		}
		out := StatsResult{
			Running:   true,
			Overall:   stats.Overall,
			Rates:     stats.Rates,
			Subflows:  stats.Subflows,
			IdleState: idleView.State,
			IdleFor:   idleView.IdleFor,
			ScreenOff: idleView.ScreenOff,
			Idle:      &idleView,
		}
		return json.Marshal(out)
	})
	if err != nil {
		log.Printf("mobile: marshal stats: %v", err)
		return `{"running":true}`
	}
	return string(data)
}

type TransportSchema struct {
	Kind          string      `json:"kind"`
	DisplayName   string      `json:"display_name"`
	Description   string      `json:"description,omitempty"`
	Engine        string      `json:"engine,omitempty"`
	EngineDisplay string      `json:"engine_display_name,omitempty"`
	DomainField   string      `json:"domain_field,omitempty"`
	DefaultScheme string      `json:"default_scheme,omitempty"`
	Fields        []app.Field `json:"fields"`
}

func GetTransportSchemas() string {
	descs := app.AllDescriptors()
	schemas := make([]TransportSchema, 0, len(descs))
	for _, d := range descs {
		engine := strings.TrimSpace(d.Engine)
		schemas = append(schemas, TransportSchema{
			Kind:          d.Kind,
			DisplayName:   d.DisplayName,
			Description:   d.Description,
			Engine:        engine,
			EngineDisplay: app.EngineName(engine),
			DomainField:   d.DomainField,
			DefaultScheme: d.DefaultScheme,
			Fields:        d.ClientFields(),
		})
	}
	sort.Slice(schemas, func(i, j int) bool { return schemas[i].Kind < schemas[j].Kind })
	data, err := json.Marshal(schemas)
	if err != nil {
		log.Printf("mobile: marshal transport schemas: %v", err)
		return "[]"
	}
	return string(data)
}
