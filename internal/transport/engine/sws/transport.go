package sws

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"golang.org/x/time/rate"

	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
	"github.com/Esteviredzu/shampoore/internal/netdial"
	"github.com/Esteviredzu/shampoore/internal/retry"
	"github.com/Esteviredzu/shampoore/internal/transport"
	"github.com/Esteviredzu/shampoore/internal/transport/netpolicy"
)

const (
	enqueueTimeout = 50 * time.Millisecond

	stableSessionLifetime = 15 * time.Second

	defaultWarmupTimeout   = 5 * time.Second
	defaultWarmupBodyLimit = 64 << 10
	defaultDialTimeout     = 10 * time.Second

	sessionDialTimeout = 2 * defaultDialTimeout

	chromeAcceptLanguage = "en-US,en;q=0.9"
	chromeAccept         = "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8"
)

var (
	shapeDefaults = Default()

	maxWSPayload    = shapeDefaults.Frame.MaxMessageBytes
	maxFrameSize    = shapeDefaults.Frame.MaxFrameBytes
	frameHeaderSize = shapeDefaults.Frame.HeaderBytes
	frameVersion    = byte(shapeDefaults.Frame.FrameVersion)

	writeTimeout  = durationMs(shapeDefaults.Pulse.WriteTimeoutMs)
	pingInterval  = durationMs(shapeDefaults.Pulse.PingIntervalMs)
	readIdleLimit = durationMs(shapeDefaults.Pulse.ReadIdleMs)

	maxBatchPayload = shapeDefaults.Batch.MaxBytes
	batchBaseDelay  = durationMs(shapeDefaults.Batch.WindowMs)
	sendQueueCap    = shapeDefaults.Batch.QueueCapacity

	defaultReconnectDelay = durationMs(shapeDefaults.Lifecycle.ReconnectBaseMs)
	reconnectMaxDelay     = durationMs(shapeDefaults.Lifecycle.ReconnectMaxMs)
	rotateIdleWindow      = durationMs(shapeDefaults.Lifecycle.RotateIdleMs)
	defaultWarmupMinDelay = durationMs(shapeDefaults.Lifecycle.WarmupMinMs)
	defaultWarmupMaxDelay = durationMs(shapeDefaults.Lifecycle.WarmupMaxMs)
	defaultRotationMin    = durationMs(shapeDefaults.Lifecycle.RotationMinMs)
	defaultRotationMax    = durationMs(shapeDefaults.Lifecycle.RotationMaxMs)
)

var warmupStartDelay = 2000 * time.Millisecond

var quietLinkFloor = netpolicy.QuietLinkFloor

const (
	idlePingInterval   = 30 * time.Second
	deepPingInterval   = 60 * time.Second
	idleFlushInterval  = 100 * time.Millisecond
	deepFlushInterval  = 250 * time.Millisecond
	idleReadIdleFactor = 3

	rotationDrainGrace = 100 * time.Millisecond
)

func durationMs(ms int) time.Duration {
	return time.Duration(ms) * time.Millisecond
}

var warmupAssetPaths = []string{"/", "/style.css", "/app.js"}

var frameMagic = [4]byte{'S', 'W', 'F', 'T'}

const frameFlagBatched byte = 1

var (
	errSessionClosed = errors.New("sws: session closed")
	errSendQueueFull = errors.New("sws: send queue full")
)

type outboundMsg struct {
	data []byte
	done chan error
}

func reportDone(msg outboundMsg, err error) {
	if msg.done == nil {
		return
	}
	select {
	case msg.done <- err:
	default:
	}
}

type recvItem struct {
	data []byte
	err  error
}

type wsTransport struct {
	cfg    Config
	logger logging.ContextLogger

	connMu    sync.Mutex
	conn      *websocket.Conn
	active    *wsSession
	sendQueue chan outboundMsg

	flushMu sync.Mutex

	recvCh chan recvItem

	batchEnabled   bool
	paddingEnabled bool

	reconnectDelay time.Duration

	profile        utlsdial.Profile
	fp             utlsdial.Fingerprint
	warmupClient   *http.Client
	wsDialer       *websocket.Dialer
	stealthSession *stealth.Session
	warmupPaths    []string
	warmupMinDelay time.Duration
	warmupMaxDelay time.Duration
	rotationMin    time.Duration
	rotationMax    time.Duration
	rotateIdle     time.Duration

	pingInterval    time.Duration
	readIdleTimeout time.Duration
	writeTimeout    time.Duration

	shape Shape
	lim   *rate.Limiter
	burst int

	lastMuxActivity atomic.Int64
	connectedOnce   atomic.Bool
	lastGapReset    atomic.Int64

	lastNetChange atomic.Int64
	lastDataAt    atomic.Int64

	startAttempt atomic.Int32

	pendingSends atomic.Int32

	networkWake chan struct{}

	retryGate *retry.Gate
	retryKey  string

	dialMu     sync.Mutex
	dialCancel context.CancelFunc

	stateMu sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	started bool
	wg      sync.WaitGroup

	warmupDone atomic.Bool

	engaged atomic.Bool

	bytesSent      atomic.Int64
	bytesDelivered atomic.Int64

	ctr transport.Counters
}

type wsSession struct {
	conn   *websocket.Conn
	queue  chan outboundMsg
	ctx    context.Context
	cancel context.CancelFunc

	lastRecv atomic.Int64

	sendMu   sync.Mutex
	done     chan struct{}
	doneOnce sync.Once

	errMu sync.Mutex
	err   error
}

func (s *wsSession) markDone() {
	if s == nil {
		return
	}
	s.doneOnce.Do(func() {
		close(s.done)
	})
}

func (s *wsSession) fail(err error) {
	if s == nil {
		return
	}
	if err == nil {
		err = errSessionClosed
	}
	s.errMu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.errMu.Unlock()
	s.markDone()
}

func (s *wsSession) sessionErr() error {
	if s == nil {
		return errSessionClosed
	}
	s.errMu.Lock()
	defer s.errMu.Unlock()
	if s.err == nil {
		return errSessionClosed
	}
	return s.err
}

func (s *wsSession) noteRecv() {
	if s != nil {
		s.lastRecv.Store(time.Now().UnixNano())
	}
}

func (t *wsTransport) noteData() {
	t.lastDataAt.Store(time.Now().UnixNano())
}

func (s *wsSession) isDone() bool {
	if s == nil || s.done == nil {
		return true
	}
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

func (s *wsSession) enqueue(msg outboundMsg, timeout time.Duration) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	if s.isDone() {
		return errSessionClosed
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case s.queue <- msg:
		return nil
	case <-s.done:
		return errSessionClosed
	case <-timer.C:
		return errSendQueueFull
	}
}

func (s *wsSession) queueLen() int {
	if s == nil || s.queue == nil {
		return 0
	}
	return len(s.queue)
}

func (s *wsSession) close() {
	if s == nil {
		return
	}
	s.markDone()
	s.cancel()
	_ = s.conn.Close()
}

func NewTransport(cfg Config, logger logging.ContextLogger) *wsTransport {
	shape := Normalize(cfg.Shape)

	ctx, cancel := context.WithCancel(context.Background())
	stealthSession := stealth.NewSession(stealth.SessionConfig{Profile: utlsdial.Profile(strings.TrimSpace(cfg.UTLSProfile))})
	fp := stealthSession.Fingerprint()
	t := &wsTransport{
		cfg:             cfg,
		logger:          logger,
		shape:           shape,
		recvCh:          make(chan recvItem, 256),
		batchEnabled:    cfg.Batch,
		paddingEnabled:  cfg.Padding,
		reconnectDelay:  durationMs(shape.Lifecycle.ReconnectBaseMs),
		profile:         fp.Profile,
		fp:              fp,
		stealthSession:  stealthSession,
		warmupPaths:     append([]string(nil), warmupAssetPaths...),
		warmupMinDelay:  durationMs(shape.Lifecycle.WarmupMinMs),
		warmupMaxDelay:  durationMs(shape.Lifecycle.WarmupMaxMs),
		rotationMin:     durationMs(shape.Lifecycle.RotationMinMs),
		rotationMax:     durationMs(shape.Lifecycle.RotationMaxMs),
		rotateIdle:      durationMs(shape.Lifecycle.RotateIdleMs),
		pingInterval:    durationMs(shape.Pulse.PingIntervalMs),
		readIdleTimeout: durationMs(shape.Pulse.ReadIdleMs),
		writeTimeout:    durationMs(shape.Pulse.WriteTimeoutMs),
		networkWake:     make(chan struct{}, 1),
		retryKey:        "sws/" + cfg.Room,
		ctx:             ctx,
		cancel:          cancel,
	}
	if kbps := shape.Rate.MaxRateKBps; kbps > 0 {
		burst := shape.Rate.BurstBytes
		if max := t.maxMessageSize(); burst < max {
			burst = max
		}
		if burst <= 0 {
			burst = shapeDefaults.Rate.BurstBytes
		}
		t.lim = rate.NewLimiter(rate.Limit(kbps*1024), burst)
		t.burst = burst
	}
	t.lastMuxActivity.Store(time.Now().UnixNano())

	t.warmupClient = stealthSession.HTTPClient(stealth.HTTPClientOptions{Timeout: defaultWarmupTimeout, HTTP1Only: true})
	t.wsDialer = stealthSession.WSDialer(stealth.WSOptions{HandshakeTimeout: defaultDialTimeout})
	return t
}

func (t *wsTransport) transportCtx() context.Context {
	t.stateMu.Lock()
	defer t.stateMu.Unlock()
	ctx := t.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	return ctx
}

func (t *wsTransport) Start(ctx context.Context) error {
	t.stateMu.Lock()
	if t.started {
		t.stateMu.Unlock()
		return nil
	}
	if t.cancel != nil {
		t.cancel()
	}
	t.ctx, t.cancel = context.WithCancel(ctx)
	t.started = true
	t.wg.Add(1)
	t.stateMu.Unlock()

	go t.runLoop()

	return nil
}

func (t *wsTransport) runLoop() {
	defer t.wg.Done()

	ctx := t.transportCtx()
	base := t.reconnectDelay
	if base <= 0 {
		base = defaultReconnectDelay
	}
	delay := base
	reconnect := false
	handshakeStreak := 0

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		release, waited, waitErr := t.acquireRetry(ctx)
		if waitErr != nil {
			return
		}
		if waited > time.Second {
			t.logger.Debug("sws: reconnect waited ", waited, " in the retry queue")
		}
		established, lifetime, err := t.connectAndServe(ctx, reconnect)
		release(err)
		if established {
			reconnect = true
			handshakeStreak = 0
			t.startAttempt.Store(0)
			if lifetime >= stableSessionLifetime {
				delay = base
				t.markStable(lifetime)
			}
		}
		if err != nil && ctx.Err() == nil {
			attempt := int(t.startAttempt.Load())
			t.startAttempt.Store(int32(attempt + 1))
			if utlsdial.HandshakeTimeout(err) {

				handshakeStreak++
				wait := netpolicy.HandshakeBackoff(handshakeStreak)
				t.logger.Warn("sws: tls handshake timed out (", handshakeStreak, " in a row), retrying in ", wait, ": ", err)
				if t.sleepReconnect(ctx, wait) {

					delay = base
					continue
				}
				delay = netpolicy.HandshakeTimeoutBase
				continue
			}

			if fast, ok := transport.FastRetry(attempt); ok && !reconnect {
				t.logger.Warn("sws: first attempt failed, retrying in ", fast, ": ", err)
				if t.sleepReconnect(ctx, fast) {
					delay = base
					continue
				}
				delay = netpolicy.HandshakeTimeoutBase
				continue
			}
			handshakeStreak = 0
			wait := nextBackoffDelay(delay)
			t.logger.Warn("sws: connection lost, reconnecting in ", wait, ": ", err)
			if t.sleepReconnect(ctx, wait) {

				delay = base
				continue
			}
			delay = nextReconnectDelay(delay, base)
		}
	}
}

func (t *wsTransport) SetRetryGate(gate *retry.Gate) {
	if t == nil {
		return
	}
	t.retryGate = gate
}

func (t *wsTransport) acquireRetry(ctx context.Context) (func(error), time.Duration, error) {
	done, wait, err := t.retryGate.Acquire(ctx, t.retryKey)
	if err != nil {
		return nil, wait, err
	}
	return func(e error) {
		done(e)
		if e == nil {
			t.retryGate.Engage()
			t.engaged.Store(true)
		}
	}, wait, nil
}

func (t *wsTransport) markStable(lifetime time.Duration) {
	if lifetime < stableSessionLifetime {
		return
	}
	t.retryGate.Stable(t.retryKey)
}

func (t *wsTransport) sleepReconnect(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.networkWake:
		return true
	case <-timer.C:
		return false
	}
}

func nextReconnectDelay(current, base time.Duration) time.Duration {
	if base <= 0 {
		base = defaultReconnectDelay
	}
	if current < base {
		current = base
	}
	next := current * 2
	if next < current || next > reconnectMaxDelay {
		next = reconnectMaxDelay
	}
	return next
}

func nextBackoffDelay(delay time.Duration) time.Duration {
	if delay <= 0 {
		return defaultReconnectDelay
	}

	jitter := time.Duration(rand.Int64N(int64(delay/4) + 1))
	return delay + jitter
}

func (t *wsTransport) connectAndServe(parent context.Context, reconnect bool) (bool, time.Duration, error) {
	var rotatedSessions sync.WaitGroup
	defer rotatedSessions.Wait()
	if err := ValidateSecureURL(t.cfg.ServerURL, t.cfg.AllowInsecureWS); err != nil {
		return false, 0, err
	}

	sess, err := t.dialSession(parent)
	if err != nil {
		return false, 0, err
	}
	started := time.Now()

	gapSignaled := t.lastGapReset.Swap(0) != 0
	t.attachSession(sess)
	if reconnect && !gapSignaled {
		t.signalReset()
	}

	t.logger.Info("sws: connected (room=", t.cfg.Room, ")")
	rotatedSessions.Add(1)
	go func() {
		defer rotatedSessions.Done()
		t.runSession(sess)
	}()

	rotate := time.NewTimer(t.nextRotationDelay())
	defer rotate.Stop()

	sessionStart := started
	hardLimit := t.rotationHardDelay()

	cur := sess
	for {
		select {
		case <-parent.Done():
			t.closeSession(cur)
			return true, time.Since(started), nil
		case <-cur.done:
			err := cur.sessionErr()
			t.closeSession(cur)
			return true, time.Since(started), err
		case <-rotate.C:
			forced := hardLimit > 0 && time.Since(sessionStart) >= hardLimit
			if !forced && idle.CurrentState() == idle.DeepIdle {

				rotate.Reset(t.nextRotationDelay())
				continue
			}
			if !t.rotationQuiescent() {

				rotate.Reset(t.busyRotationRetry())
				continue
			}
			next, derr := t.dialSession(parent)
			if derr != nil {
				t.logger.Warn("sws: rotate: ", derr)
				rotate.Reset(t.rotationRetryDelay())
				continue
			}
			if !t.rotationQuiescent() {
				next.close()
				rotate.Reset(t.busyRotationRetry())
				continue
			}

			old := cur
			cur = next

			t.attachSession(next)
			rotatedSessions.Add(1)
			go func() {
				defer rotatedSessions.Done()
				t.runSession(next)
			}()

			t.drainAndCloseSession(old, 500*time.Millisecond)
			sessionStart = time.Now()
			t.logger.Info("sws: connection rotated")
			rotate.Reset(t.nextRotationDelay())
		}
	}
}

func (t *wsTransport) rotationHardDelay() time.Duration {
	maxD := t.rotationMax
	if maxD <= 0 {
		maxD = defaultRotationMax
	}
	return maxD + 2*t.pingWait()
}

func (t *wsTransport) rotationRetryDelay() time.Duration {
	if d := t.reconnectDelay; d > 0 {
		return d
	}
	return defaultReconnectDelay
}

func (t *wsTransport) dialSession(parent context.Context) (*wsSession, error) {
	room := RoomForUser(t.cfg.Room, t.cfg.UserID)
	wsURL, err := buildStreamURL(t.cfg.ServerURL, room)
	if err != nil {
		return nil, err
	}

	dialCtx, cancelDial := context.WithTimeout(parent, transport.AttemptTimeout(int(t.startAttempt.Load()), sessionDialTimeout))
	t.dialMu.Lock()
	t.dialCancel = cancelDial
	t.dialMu.Unlock()
	defer func() {
		cancelDial()
		t.dialMu.Lock()
		t.dialCancel = nil
		t.dialMu.Unlock()
	}()

	startWarmup := func() {
		if t.warmupDone.CompareAndSwap(false, true) {
			t.wg.Add(1)
			go func() { defer t.wg.Done(); t.warmupAfterConnect(t.transportCtx(), wsURL) }()
		}
	}

	dialer := t.newDialer()
	dialer.Subprotocols = AuthProtocols(room, t.cfg.Password, time.Now())
	header := t.handshakeHeader(wsURL)
	conn, resp, err := dialer.DialContext(dialCtx, wsURL, header)
	if err != nil {
		if resp != nil {
			if resp.Body != nil {
				_ = resp.Body.Close()
			}
			return nil, fmt.Errorf("dial: %w (HTTP %d)", err, resp.StatusCode)
		}
		return nil, fmt.Errorf("dial: %w", err)
	}
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}

	conn.SetReadLimit(int64(t.shape.Frame.MaxMessageBytes))
	_ = conn.SetReadDeadline(time.Now().Add(t.pingWait()))

	sessCtx, cancel := context.WithCancel(parent)
	sess := &wsSession{
		conn:   conn,
		ctx:    sessCtx,
		cancel: cancel,
		done:   make(chan struct{}),
	}
	conn.SetPongHandler(func(string) error {
		sess.noteRecv()
		return conn.SetReadDeadline(time.Now().Add(t.pingWait()))
	})
	if t.batchEnabled {
		sess.queue = make(chan outboundMsg, t.queueCapacity())
	}

	if err := t.sendHello(conn); err != nil {
		cancel()
		_ = conn.Close()
		return nil, err
	}

	startWarmup()
	return sess, nil
}

func (t *wsTransport) sendHello(conn *websocket.Conn) error {
	room := RoomForUser(t.cfg.Room, t.cfg.UserID)
	if strings.TrimSpace(room) == "" {
		return nil
	}
	hello, err := EncodeHello(room, t.cfg.Password, time.Now())
	if err != nil {
		return fmt.Errorf("sws: encode hello: %w", err)
	}
	_ = conn.SetWriteDeadline(time.Now().Add(t.writeTimeout))
	if err := conn.WriteMessage(websocket.TextMessage, hello); err != nil {
		return fmt.Errorf("%w: sws: write hello: %v", transport.ErrTransportReset, err)
	}
	return nil
}

func (t *wsTransport) queueCapacity() int {
	if n := t.shape.Batch.QueueCapacity; n > 0 {
		return n
	}
	return sendQueueCap
}

func (t *wsTransport) batchLimit() int {
	if n := t.shape.Batch.MaxBytes; n > 0 {
		return n
	}
	return maxBatchPayload
}

func (t *wsTransport) pingWait() time.Duration {
	limit := t.readIdleTimeout
	if limit <= 0 {
		limit = readIdleLimit
	}

	if floor := t.pingEvery() * idleReadIdleFactor; floor > limit {
		limit = floor
	}
	if limit < quietLinkFloor {
		limit = quietLinkFloor
	}
	return limit
}

func (t *wsTransport) pingEvery() time.Duration {
	base := t.pingInterval
	if base <= 0 {
		base = pingInterval
	}
	return netpolicy.IdleInterval(base, idlePingInterval, deepPingInterval)
}

func (t *wsTransport) newDialer() *websocket.Dialer {
	if t.wsDialer != nil {
		d := *t.wsDialer
		return &d
	}
	return &websocket.Dialer{
		HandshakeTimeout: defaultDialTimeout,

		EnableCompression: true,
		NetDialContext: (&net.Dialer{
			Timeout: defaultDialTimeout,
			Control: netdial.Control,
		}).DialContext,
	}
}

func (t *wsTransport) handshakeHeader(wsURL string) http.Header {
	return t.stealthSession.WSHeaders(wsURL, nil)
}

func (t *wsTransport) warmupAfterConnect(ctx context.Context, wsURL string) {
	if delay := warmupStartDelay; delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
	t.warmup(ctx, wsURL)
}

func (t *wsTransport) warmup(ctx context.Context, wsURL string) {
	base, err := httpBaseURL(wsURL)
	if err != nil {
		return
	}
	paths := t.warmupPaths
	if len(paths) == 0 {
		return
	}
	count := 2
	if len(paths) >= 3 && rand.IntN(2) == 1 {
		count = 3
	}
	if count > len(paths) {
		count = len(paths)
	}

	for i := 0; i < count; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(t.nextWarmupPause()):
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+paths[i], nil)
		if err != nil {
			return
		}
		if err := t.stealthSession.ApplyHeaders(req, stealth.NavDocument); err != nil {
			return
		}
		resp, err := t.warmupClient.Do(req)
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, defaultWarmupBodyLimit))
		_ = resp.Body.Close()
	}
}

func (t *wsTransport) runSession(sess *wsSession) {
	var sessionWG sync.WaitGroup
	launch := func(fn func()) { sessionWG.Add(1); go func() { defer sessionWG.Done(); fn() }() }
	launch(func() { t.readLoop(sess.ctx, sess) })
	launch(func() { t.watchSession(sess) })
	if sess.queue != nil {
		launch(func() { t.sendLoop(sess.ctx, sess) })
	}
	defer sessionWG.Wait()
	select {
	case <-sess.done:
	case <-sess.ctx.Done():
		sess.close()
	}
}

func (t *wsTransport) watchSession(sess *wsSession) {
	timer := time.NewTimer(t.pingEvery())
	defer timer.Stop()
	changes := idle.Current().Changes()

	for {
		select {
		case <-sess.ctx.Done():
			return
		case <-sess.done:
			return
		case <-changes:

			changes = idle.Current().Changes()
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(t.pingEvery())
			continue
		case <-timer.C:
			timer.Reset(t.pingEvery())
			limit := t.pingWait()
			last := sess.lastRecv.Load()
			if last == 0 {
				continue
			}
			if time.Since(time.Unix(0, last)) < limit {
				continue
			}
			if t.logger != nil {
				t.logger.Warn("sws: session silent for ", limit, ", dropping the connection")
			}
			sess.fail(fmt.Errorf("%w: sws: session silent for %s", transport.ErrTransportReset, limit))
			sess.close()
			return
		}
	}
}

func (t *wsTransport) attachSession(sess *wsSession) {
	t.connMu.Lock()
	t.conn = sess.conn
	t.active = sess
	t.sendQueue = sess.queue
	t.connMu.Unlock()
	t.connectedOnce.Store(true)
	t.lastGapReset.Store(0)
	t.noteActivity()
}

func (t *wsTransport) isActive(sess *wsSession) bool {
	t.connMu.Lock()
	active := t.active == sess
	t.connMu.Unlock()
	return active
}

func (t *wsTransport) activeSession() *wsSession {
	t.connMu.Lock()
	sess := t.active
	t.connMu.Unlock()
	return sess
}

func (t *wsTransport) sessionGapReset() bool {
	if !t.connectedOnce.Load() || t.activeSession() != nil {
		return false
	}
	window := int64(t.pingWait())
	if window <= 0 {
		window = int64(readIdleLimit)
	}
	now := time.Now().UnixNano()
	last := t.lastGapReset.Load()
	if last != 0 && now-last < window {
		return false
	}
	return t.lastGapReset.CompareAndSwap(last, now)
}

func (t *wsTransport) noteActivity() {
	t.lastMuxActivity.Store(time.Now().UnixNano())
}

func (t *wsTransport) idle() bool {
	last := t.lastMuxActivity.Load()
	if last == 0 {
		return true
	}
	window := t.rotateIdle
	if window <= 0 {
		window = rotateIdleWindow
	}
	return time.Since(time.Unix(0, last)) >= window
}

func (t *wsTransport) rotationQuiescent() bool {
	if !t.idle() || t.pendingSends.Load() > 0 {
		return false
	}
	snap := idle.Current().Snapshot()
	return snap.ActiveStreams == 0 && snap.QueuedBytes == 0
}

func (t *wsTransport) busyRotationRetry() time.Duration {
	return time.Second
}

func (t *wsTransport) drainAndCloseSession(sess *wsSession, timeout time.Duration) {
	if sess == nil {
		return
	}
	if timeout <= 0 {
		t.closeSession(sess)
		return
	}
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for sess.queueLen() > 0 {
		select {
		case <-deadline.C:
			t.closeSession(sess)
			return
		case <-tick.C:
		}
	}

	grace := time.NewTimer(rotationDrainGrace)
	defer grace.Stop()
	select {
	case <-grace.C:
	case <-deadline.C:
	case <-sess.ctx.Done():
	}
	t.closeSession(sess)
}

func (t *wsTransport) closeSession(sess *wsSession) {
	if sess == nil {
		return
	}
	sess.close()
	t.failPending(sess, errSessionClosed)
	t.detachConn(sess.conn)
}

func (t *wsTransport) failPending(sess *wsSession, reason error) {
	if sess == nil || sess.queue == nil {
		return
	}
	for {
		select {
		case msg := <-sess.queue:
			reportDone(msg, reason)
		default:
			return
		}
	}
}

func (t *wsTransport) nextWarmupPause() time.Duration {
	return randomBetween(t.warmupMinDelay, t.warmupMaxDelay, defaultWarmupMinDelay, defaultWarmupMaxDelay)
}

func (t *wsTransport) nextRotationDelay() time.Duration {
	return randomBetween(t.rotationMin, t.rotationMax, defaultRotationMin, defaultRotationMax)
}

func randomBetween(minD, maxD, defMin, defMax time.Duration) time.Duration {
	if minD <= 0 {
		minD = defMin
	}
	if maxD <= 0 {
		maxD = defMax
	}
	if maxD <= minD {
		return minD
	}
	return minD + time.Duration(rand.Int64N(int64(maxD-minD)))
}

func httpBaseURL(wsURL string) (string, error) {
	u, err := url.Parse(wsURL)
	if err != nil {
		return "", err
	}
	switch u.Scheme {
	case "wss":
		u.Scheme = "https"
	case "ws":
		u.Scheme = "http"
	case "https", "http":
	default:
		return "", fmt.Errorf("sws: unsupported scheme %q", u.Scheme)
	}
	p := u.Path
	if idx := strings.Index(p, "/ws"); idx >= 0 {
		p = p[:idx]
	}
	u.Path = p
	u.RawPath = ""
	u.RawQuery = ""
	u.Fragment = ""
	return strings.TrimSuffix(u.String(), "/"), nil
}

func (t *wsTransport) detachConn(conn *websocket.Conn) {
	_ = conn.Close()
	t.connMu.Lock()
	if t.conn == conn {
		t.conn = nil
		t.active = nil
		t.sendQueue = nil
	}
	t.connMu.Unlock()
}

func (t *wsTransport) failConnSession(conn *websocket.Conn, err error) {
	if conn == nil {
		return
	}
	t.connMu.Lock()
	sess := t.active
	if sess != nil && sess.conn != conn {
		sess = nil
	}
	t.connMu.Unlock()
	if sess != nil {
		sess.fail(fmt.Errorf("%w: %v", transport.ErrTransportReset, err))
	}
	t.detachConn(conn)
}

func (t *wsTransport) signalReset() {
	dropped := 0
drain:
	for {
		select {
		case item := <-t.recvCh:
			if item.err == nil {
				dropped++
			}
		default:
			break drain
		}
	}
	if dropped > 0 && t.logger != nil {
		t.logger.Warn("sws: dropped ", dropped, " stale messages of the previous session")
	}

	resetErr := fmt.Errorf("%w: sws: session reconnected", transport.ErrTransportReset)
	select {
	case t.recvCh <- recvItem{err: resetErr}:
	case <-t.transportCtx().Done():
	}
}

func (t *wsTransport) NotifyNetworkChanged() {
	now := time.Now().UnixNano()

	if netpolicy.Debounced(t.lastNetChange.Load(), now) {
		return
	}
	t.lastNetChange.Store(now)

	t.startAttempt.Store(0)
	t.retryGate.Poke()
	if t.warmupClient != nil {
		t.warmupClient.CloseIdleConnections()
	}

	t.dialMu.Lock()
	cancelDial := t.dialCancel
	t.dialMu.Unlock()
	if cancelDial != nil {
		cancelDial()
	}
	select {
	case t.networkWake <- struct{}{}:
	default:
	}

	if netpolicy.Busy(t.lastDataAt.Load(), now) {
		if t.logger != nil {
			t.logger.Debug("sws: network changed during active transfer; keeping the live session")
		}
		return
	}

	t.connMu.Lock()
	conn := t.conn
	t.connMu.Unlock()
	if conn == nil {
		return
	}
	if t.logger != nil {
		t.logger.Info("sws: network changed, reconnecting")
	}
	if err := conn.Close(); err != nil && t.logger != nil {
		t.logger.Debug("sws: close for reconnect: ", err)
	}
}

func (t *wsTransport) Stop(ctx context.Context) error {
	t.stateMu.Lock()
	if !t.started {
		t.stateMu.Unlock()
		return nil
	}
	t.started = false
	cancel := t.cancel
	t.stateMu.Unlock()

	if cancel != nil {
		cancel()
	}
	t.wg.Wait()
	if t.warmupClient != nil {
		t.warmupClient.CloseIdleConnections()
	}
	if t.logger != nil {
		t.logger.Info("sws: stopped")
	}
	return nil
}

func (t *wsTransport) Send(ctx context.Context, data []byte) error {
	t.noteActivity()
	if len(data) > 0 {

		idle.Observe(int64(len(data)), 0)
	}
	if !t.batchEnabled {
		if t.paddingEnabled {
			frame := encodeFrame([][]byte{data}, false, true, t.shape.Padding)
			return t.sendRaw(ctx, frame)
		}
		return t.sendRaw(ctx, data)
	}

	cp := make([]byte, len(data))
	copy(cp, data)

	t.connMu.Lock()
	sess := t.active
	t.connMu.Unlock()
	if sess == nil || sess.queue == nil {
		return fmt.Errorf("%w: sws: no active connection", transport.ErrTransportReset)
	}

	msg := outboundMsg{data: cp, done: make(chan error, 1)}

	t.pendingSends.Add(1)
	defer t.pendingSends.Add(-1)

	if err := sess.enqueue(msg, enqueueTimeout); err != nil {
		if errors.Is(err, errSendQueueFull) {
			return err
		}
		return fmt.Errorf("%w: sws: %v", transport.ErrTransportReset, err)
	}

	select {
	case err := <-msg.done:
		if err != nil {
			return fmt.Errorf("%w: sws: %v", transport.ErrTransportReset, err)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-t.transportCtx().Done():
		return errors.New("sws: transport stopped")
	}
}

func (t *wsTransport) sendLoop(ctx context.Context, sess *wsSession) {
	conn := sess.conn
	queue := sess.queue
	var batch []outboundMsg
	var batchBytes int

	defer func() {
		for _, msg := range batch {
			reportDone(msg, errSessionClosed)
		}
		t.failPending(sess, errSessionClosed)
	}()

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		payloads := make([][]byte, len(batch))
		for i := range batch {
			payloads[i] = batch[i].data
		}
		frame := encodeFrame(payloads, true, t.paddingEnabled, t.shape.Padding)
		err := t.sendRawTo(ctx, conn, frame)

		for _, msg := range batch {
			reportDone(msg, err)
		}
		if err != nil {
			if t.logger != nil {
				t.logger.Warn("sws: flush batch failed (", len(batch), " msgs / ",
					batchBytes, " bytes): ", err)
			}
			batch = nil
			batchBytes = 0
			return err
		}
		batch = nil
		batchBytes = 0
		return nil
	}

	timer := time.NewTimer(t.nextFlushDelay())
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()
	timerC := timer.C
	armed := false
	arm := func() {
		if armed {
			return
		}
		timer.Reset(t.nextFlushDelay())
		armed = true
	}
	disarm := func() {
		if !armed {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		armed = false
	}

	for {
		select {
		case <-ctx.Done():
			if err := flush(); err != nil && t.logger != nil {
				t.logger.Debug("sws: final flush during shutdown: ", err)
			}
			return
		case msg := <-queue:
			batch = append(batch, msg)
			batchBytes += len(msg.data)

		drain:
			for batchBytes < t.batchLimit() {
				select {
				case more := <-queue:
					batch = append(batch, more)
					batchBytes += len(more.data)
				default:
					break drain
				}
			}

			if batchBytes >= t.batchLimit() || t.pendingSends.Load() > 0 {
				if err := flush(); err != nil {
					sess.fail(fmt.Errorf("%w: sws: flush: %v", transport.ErrTransportReset, err))
					return
				}
				disarm()
				continue
			}

			arm()
		case <-timerC:
			armed = false
			if err := flush(); err != nil {
				sess.fail(fmt.Errorf("%w: sws: flush: %v", transport.ErrTransportReset, err))
				return
			}
		}
	}
}

func (t *wsTransport) nextFlushDelay() time.Duration {
	window := durationMs(t.shape.Batch.WindowMs)
	if window <= 0 {
		window = batchBaseDelay
	}
	switch idle.CurrentState() {
	case idle.Idle:
		if idleFlushInterval > window {
			window = idleFlushInterval
		}
	case idle.DeepIdle:
		if deepFlushInterval > window {
			window = deepFlushInterval
		}
	default:
		jitter := durationMs(t.shape.Batch.JitterMs)
		if jitter > 0 {
			window += time.Duration(rand.IntN(int(jitter)))
		}
	}
	return window
}

func (t *wsTransport) sendRaw(ctx context.Context, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	t.connMu.Lock()
	conn := t.conn
	t.connMu.Unlock()
	if conn == nil {
		return fmt.Errorf("%w: sws: no active connection", transport.ErrTransportReset)
	}
	return t.sendRawTo(ctx, conn, data)
}

func (t *wsTransport) sendRawTo(ctx context.Context, conn *websocket.Conn, data []byte) error {
	if conn == nil {
		return fmt.Errorf("%w: sws: no active connection", transport.ErrTransportReset)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := t.waitBudget(ctx, len(data)); err != nil {
		return err
	}

	t.flushMu.Lock()
	_ = conn.SetWriteDeadline(time.Now().Add(t.writeTimeout))

	err := conn.WriteMessage(websocket.TextMessage, wrapDownlink(data))
	t.flushMu.Unlock()

	if err != nil {

		t.failConnSession(conn, fmt.Errorf("sws: write: %w", err))
		return fmt.Errorf("sws: write: %w", err)
	}

	t.bytesSent.Add(int64(len(data)))
	t.ctr.NetworkSent.Add(int64(len(data)))
	t.noteData()
	return nil
}

func (t *wsTransport) waitBudget(ctx context.Context, n int) error {
	if t.lim == nil || n <= 0 {
		return nil
	}
	burst := t.burst
	if burst <= 0 {
		burst = n
	}
	for n > 0 {
		chunk := n
		if chunk > burst {
			chunk = burst
		}
		if err := t.lim.WaitN(ctx, chunk); err != nil {
			if cerr := ctx.Err(); cerr != nil {
				return cerr
			}
			return fmt.Errorf("%w: sws: rate limit: %v", transport.ErrTransportReset, err)
		}
		n -= chunk
	}
	return nil
}

func (t *wsTransport) Receive(ctx context.Context) ([]byte, error) {

	if t.sessionGapReset() {
		return nil, fmt.Errorf("%w: sws: session lost", transport.ErrTransportReset)
	}
	tctx := t.transportCtx()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-tctx.Done():
		return nil, tctx.Err()
	case item := <-t.recvCh:
		if item.err != nil {
			return nil, item.err
		}
		t.noteActivity()
		if len(item.data) > 0 {
			idle.Observe(0, int64(len(item.data)))
		}
		return item.data, nil
	}
}

func (t *wsTransport) maxMessageSize() int {
	if n := t.shape.Frame.MaxFrameBytes; n > 0 {
		return n
	}
	return maxFrameSize
}

func (t *wsTransport) MaxMessageSize() int   { return t.maxMessageSize() }
func (t *wsTransport) BytesDelivered() int64 { return t.bytesDelivered.Load() }
func (t *wsTransport) BytesAcked() int64     { return t.bytesSent.Load() }

func (t *wsTransport) WalkLayers() []transport.Layer {
	return []transport.Layer{{
		Kind: "pipe", Type: "sws", Engine: "sws", Name: "ws", Snapshot: t.ctr.Snapshot(),
	}}
}

func (t *wsTransport) SelfHealing() bool { return true }

func (t *wsTransport) ResetPools() {
	if t == nil {
		return
	}
	if t.warmupClient != nil {
		t.warmupClient.CloseIdleConnections()
	}
}

func (t *wsTransport) readLoop(ctx context.Context, sess *wsSession) {
	conn := sess.conn
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil || sess.isDone() {
				return
			}
			sess.fail(fmt.Errorf("%w: sws: read: %v", transport.ErrTransportReset, err))
			return
		}
		sess.noteRecv()
		t.noteData()

		_ = conn.SetReadDeadline(time.Now().Add(t.pingWait()))

		t.bytesDelivered.Add(int64(len(data)))
		t.ctr.NetworkRecv.Add(int64(len(data)))

		if wire, wrapped := unwrapDownlink(data); wrapped {
			data = wire
		}

		msgs, ok := decodeFrame(data)
		if !ok {
			msgs = [][]byte{data}
		}

		for _, m := range msgs {
			select {
			case <-ctx.Done():
				return
			default:
			}
			select {
			case t.recvCh <- recvItem{data: m}:
			case <-ctx.Done():
				return
			case <-sess.done:
				return
			}
		}
	}
}

func ValidateSecureURL(raw string, allowInsecure bool) error {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return errors.New("sws: server_url is empty")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return fmt.Errorf("sws: invalid server_url: %q", raw)
	}
	switch strings.ToLower(u.Scheme) {
	case "wss", "https":
		return nil
	case "ws", "http":
		if !allowInsecure {
			return errors.New("sws: insecure ws:// is disabled; use wss:// or set allow_insecure_ws: true")
		}
		return nil
	default:
		return fmt.Errorf("sws: invalid scheme: %s", u.Scheme)
	}
}

func BuildWSURL(base, room string) (string, error) {
	base = strings.TrimSpace(base)
	room = strings.TrimSpace(room)
	if base == "" {
		return "", errors.New("sws: server_url is empty")
	}
	if room == "" {
		return "", errors.New("sws: room is empty")
	}

	switch {
	case strings.HasPrefix(base, "https://"):
		base = "wss://" + base[len("https://"):]
	case strings.HasPrefix(base, "http://"):
		base = "ws://" + base[len("http://"):]
	case strings.HasPrefix(base, "wss://"), strings.HasPrefix(base, "ws://"):
	default:
		return "", fmt.Errorf("sws: invalid scheme: %s", base)
	}

	base = strings.TrimSuffix(base, "/")
	u, err := url.Parse(base)
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("sws: parse server_url: %w", err)
	}

	escaped := url.PathEscape(room)
	if strings.HasSuffix(u.Path, "/ws") || u.Path == "/ws" {
		return base + "/" + escaped, nil
	}
	return base + "/ws/" + escaped, nil
}

func buildStreamURL(base, room string) (string, error) {
	raw, err := BuildWSURL(base, room)
	if err != nil {
		return "", err
	}
	idx := strings.Index(raw, "/ws/")
	if idx < 0 {
		return raw, nil
	}
	return raw[:idx] + "/ws/stream", nil
}

func encodeFrame(msgs [][]byte, batched, padding bool, pad Padding) []byte {
	payloadLen := 0
	if batched {
		for _, m := range msgs {
			payloadLen += 4 + len(m)
		}
	} else if len(msgs) > 0 {
		payloadLen = len(msgs[0])
	}

	var flags byte
	if batched {
		flags |= frameFlagBatched
	}

	var padLen int
	if padding {
		padLen = PadLen(pad, payloadLen)
	}

	totalLen := frameHeaderSize + payloadLen + padLen
	out := make([]byte, 0, totalLen)
	out = append(out, frameMagic[:]...)
	out = append(out, frameVersion, flags)

	var tmp [4]byte
	binary.BigEndian.PutUint16(tmp[0:2], uint16(padLen))
	out = append(out, tmp[0:2]...)
	binary.BigEndian.PutUint32(tmp[0:4], uint32(payloadLen))
	out = append(out, tmp[:]...)

	if batched {
		for _, m := range msgs {
			binary.BigEndian.PutUint32(tmp[0:4], uint32(len(m)))
			out = append(out, tmp[:]...)
			out = append(out, m...)
		}
	} else if len(msgs) > 0 {
		out = append(out, msgs[0]...)
	}

	if padLen > 0 {
		start := len(out)
		out = out[:start+padLen]
		netpolicy.FillRandom(out[start:])
	}
	return out
}

type frameEnvelope struct {
	Type string `json:"type"`
	TS   int64  `json:"ts"`
	Data string `json:"d,omitempty"`
}

func wrapDownlink(wire []byte) []byte {
	envelope := frameEnvelope{
		Type: "tick",
		TS:   time.Now().Unix(),
		Data: base64.RawStdEncoding.EncodeToString(wire),
	}
	body, err := json.Marshal(envelope)
	if err != nil {
		return wire
	}
	return PadPayload(body, shapeDefaults.Padding)
}

func unwrapDownlink(data []byte) ([]byte, bool) {
	trimmed := bytes.TrimRight(data, " ")
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, false
	}
	var envelope frameEnvelope
	if err := json.Unmarshal(trimmed, &envelope); err != nil {
		return nil, false
	}
	if envelope.Data == "" {
		return nil, false
	}
	wire, err := base64.RawStdEncoding.DecodeString(envelope.Data)
	if err != nil {
		return nil, false
	}
	return wire, true
}

func decodeFrame(data []byte) ([][]byte, bool) {
	if len(data) < frameHeaderSize {
		return nil, false
	}
	if data[0] != frameMagic[0] || data[1] != frameMagic[1] ||
		data[2] != frameMagic[2] || data[3] != frameMagic[3] {
		return nil, false
	}
	if data[4] != frameVersion {
		return nil, false
	}
	flags := data[5]
	padLen := int(binary.BigEndian.Uint16(data[6:8]))
	payloadLen := int(binary.BigEndian.Uint32(data[8:12]))
	total := frameHeaderSize + payloadLen + padLen
	if total < frameHeaderSize || len(data) < total {
		return nil, false
	}
	payload := data[frameHeaderSize : frameHeaderSize+payloadLen]

	if flags&frameFlagBatched != 0 {
		var msgs [][]byte
		off := 0
		for off+4 <= len(payload) {
			l := int(binary.BigEndian.Uint32(payload[off : off+4]))
			off += 4
			if l < 0 || off+l > len(payload) {
				return nil, false
			}
			msgs = append(msgs, payload[off:off+l])
			off += l
		}
		if off != len(payload) {
			return nil, false
		}
		return msgs, true
	}

	return [][]byte{payload}, true
}

func randomPadLen(payloadLen int) int {
	return PadLen(shapeDefaults.Padding, payloadLen)
}

var _ transport.Transport = (*wsTransport)(nil)
var _ transport.Telemetry = (*wsTransport)(nil)
