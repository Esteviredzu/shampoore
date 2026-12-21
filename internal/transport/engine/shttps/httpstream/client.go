package httpstream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mrand "math/rand/v2"

	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
	"github.com/Esteviredzu/shampoore/internal/retry"
	"github.com/Esteviredzu/shampoore/internal/transport"
	"github.com/Esteviredzu/shampoore/internal/transport/netpolicy"
)

const (
	sendAckTimeout   = 20 * time.Second
	httpRequestLimit = 25 * time.Second

	recvQueueCap = 1024
	sendQueueCap = 4096

	uplinkNackResendGap = 50 * time.Millisecond

	uplinkMaxFrames = 256

	uplinkColdStartWait = 3 * time.Second
)

var errPeerClosed = errors.New("httpstream: peer closed session")

type fatalDownlink struct{ err error }

func (f fatalDownlink) Error() string { return f.err.Error() }
func (f fatalDownlink) Unwrap() error { return f.err }

func fatal(err error) error {
	if err == nil {
		return nil
	}
	if !errors.Is(err, transport.ErrTransportReset) {
		err = fmt.Errorf("%w: %v", transport.ErrTransportReset, err)
	}
	return fatalDownlink{err: err}
}

func isFatalDownlink(err error) bool {
	var f fatalDownlink
	return errors.As(err, &f)
}

var requestTimeout = httpRequestLimit

var downlinkHeadersTimeout = 10 * time.Second

const (
	downlinkAckWatermark         = 1 << 20
	downlinkAckUrgentMinInterval = 15 * time.Millisecond
	downlinkAckCoalesceMin       = 10 * time.Millisecond
	downlinkAckCoalesceMax       = 20 * time.Millisecond
)

var downlinkAckMinInterval = 40 * time.Millisecond

const (
	idleKeepAliveInterval     = 30 * time.Second
	deepIdleKeepAliveInterval = 60 * time.Second
	idleDecoyMin              = 120 * time.Second
	idleDecoyMax              = 300 * time.Second
)

type outboundMsg struct {
	data []byte
	done chan error

	resend *uplinkFrame
}

type recvItem struct {
	data []byte
	err  error
}

type Client struct {
	profile MimicProfile
	cfg     ClientConfig
	logger  logging.ContextLogger
	info    SessionInfo
	sid     [16]byte

	httpClient *http.Client
	fp         utlsdial.Fingerprint

	dialGate *dialGate

	stateMu sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	started bool
	wg      sync.WaitGroup

	sendCh chan outboundMsg
	recvCh chan recvItem

	epoch           atomic.Uint32
	serverGen       atomic.Uint32
	genBound        atomic.Bool
	genResetPending atomic.Bool
	downlinkNext    atomic.Uint64
	downlinkCursor  atomic.Uint64

	pendingSends atomic.Int32
	resetPending atomic.Bool
	wake         chan struct{}
	netWake      chan struct{}

	resourceMu sync.Mutex
	itemID     string
	userID     string
	browser    string
	deviceID   string
	tagHex     string
	rangeTotal int64
	rangeOff   atomic.Int64
	rangeEnd   atomic.Int64

	fastAttempt atomic.Bool

	retryGate *retry.Gate
	retryKey  string

	dlAttemptMu      sync.Mutex
	dlAttemptRelease func(error)

	downlinkUp     atomic.Bool
	downlinkUpOnce sync.Once
	downlinkUpCh   chan struct{}

	ulMu     sync.Mutex
	ulCtx    context.Context
	ulCancel context.CancelFunc

	ackWake          chan struct{}
	ackUrgent        chan struct{}
	lastAckAt        atomic.Int64
	downlinkAckBytes atomic.Int64

	dlMu     sync.Mutex
	dlCancel context.CancelFunc

	lastNetChange atomic.Int64
	lastDataAt    atomic.Int64

	seqMu         sync.Mutex
	nextUplinkSeq uint64

	frameMu sync.Mutex
	frames  map[uint64]*uplinkFrame

	bytesDelivered atomic.Int64
	bytesAcked     atomic.Int64
	ctr            transport.Counters
}

type uplinkFrame struct {
	seq      uint64
	wire     []byte
	useful   int
	messages int

	delivered atomic.Bool

	mu       sync.Mutex
	lastSent time.Time
	resends  int
}

func (f *uplinkFrame) noteSent() {
	f.mu.Lock()
	f.lastSent = time.Now()
	f.mu.Unlock()
}

func (f *uplinkFrame) allowResend(now time.Time) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.resends > 0 && now.Sub(f.lastSent) < uplinkNackResendGap {
		return false
	}
	f.resends++
	f.lastSent = now
	return true
}

func (f *uplinkFrame) resent() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.resends > 0
}

func NewClient(profile MimicProfile, cfg ClientConfig) (*Client, error) {
	profile = profile.Normalize()
	if err := profile.Validate(); err != nil {
		return nil, err
	}
	cfg, err := normalizeClientConfig(profile, cfg)
	if err != nil {
		return nil, err
	}
	sid, err := parseSessionID(cfg.SessionID)
	if err != nil {
		return nil, err
	}
	info := SessionInfo{
		SessionID:  cfg.SessionID,
		Namespace:  cfg.Namespace,
		UserID:     cfg.UserID,
		ExitNodeID: cfg.ExitNodeID,
		Role:       cfg.Role,
	}

	httpClient := cfg.HTTPClient

	fp := utlsdial.Resolve(utlsdial.Profile(profile.UTLSProfile)).WithALPN(utlsdial.HTTPTransportALPN)
	if httpClient == nil {
		tr := utlsdial.NewHTTPTransportFP(fp)
		httpClient = &http.Client{Transport: tr}
	}

	if httpClient.CheckRedirect == nil {
		httpClient = &http.Client{
			Transport: httpClient.Transport,
			Jar:       httpClient.Jar,
			Timeout:   httpClient.Timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}

	dialGate := newDialGate()
	httpClient = withDialGate(httpClient, dialGate)

	c := &Client{
		profile:    profile,
		cfg:        cfg,
		logger:     cfg.Logger,
		info:       info,
		sid:        sid,
		httpClient: httpClient,
		fp:         fp,
		dialGate:   dialGate,
		sendCh:     make(chan outboundMsg, sendQueueCap),
		recvCh:     make(chan recvItem, recvQueueCap),
		wake:       make(chan struct{}, 1),
		netWake:    make(chan struct{}, 1),
		ackWake:    make(chan struct{}, 1),
		ackUrgent:  make(chan struct{}, 1),
	}
	c.epoch.Store(1)
	c.downlinkNext.Store(1)
	c.nextUplinkSeq = 1
	c.frames = make(map[uint64]*uplinkFrame)
	c.downlinkUpCh = make(chan struct{})
	c.retryKey = retryKeyForBaseURL(cfg.BaseURL)
	c.resetResource()
	return c, nil
}

func (c *Client) resetResource() {
	item := randomHex(16)
	user := randomHex(16)
	browser := browserName(c.fp.Profile)
	device := randomHex(16)
	tag := randomHex(16)
	total := c.profile.NextRangeTotal()
	if total <= 0 {
		total = int64(c.profile.MaxStreamBytes)
	}

	c.resourceMu.Lock()
	c.itemID = item
	c.userID = user
	c.browser = browser
	c.deviceID = device
	c.tagHex = tag
	c.rangeTotal = total
	c.resourceMu.Unlock()

	c.rangeOff.Store(0)
}

func (c *Client) rotateResourceIfNeeded() {
	c.resourceMu.Lock()
	total := c.rangeTotal
	c.resourceMu.Unlock()
	if total <= 0 {
		return
	}
	if c.rangeOff.Load() >= total {
		c.resetResource()
	}
}

func browserName(profile utlsdial.Profile) string {
	switch profile {
	case utlsdial.ProfileFirefox:
		return "Firefox"
	case utlsdial.ProfileSafari, utlsdial.ProfileIOS:
		return "Safari"
	case utlsdial.ProfileEdge:
		return "Edge"
	default:
		return "Chrome"
	}
}

func (c *Client) placeholders(cursor, seq uint64) PlaceholderValues {
	off := c.rangeOff.Load()
	c.resourceMu.Lock()
	item, device, browser, user, tag := c.itemID, c.deviceID, c.browser, c.userID, c.tagHex
	total := c.rangeTotal
	c.resourceMu.Unlock()
	return PlaceholderValues{
		ID:      item,
		Item:    item,
		Device:  device,
		Browser: browser,
		User:    user,
		Tag:     tag,
		Seq:     seq,
		Cursor:  cursor,
		Offset:  off,
		End:     c.rangeEnd.Load(),
		Total:   total,
	}
}

func (c *Client) downlinkReady() <-chan struct{} { return c.downlinkUpCh }

func (c *Client) markDownlinkUp() {
	if c.downlinkUp.CompareAndSwap(false, true) {
		c.downlinkUpOnce.Do(func() {
			if c.downlinkUpCh != nil {
				close(c.downlinkUpCh)
			}
		})
	}
}

func retryKeyForBaseURL(base string) string {
	host := strings.TrimSpace(base)
	if u, err := url.Parse(base); err == nil && u.Host != "" {
		host = u.Host
	}
	if host = strings.TrimSpace(host); host == "" {
		host = "default"
	}
	return "httpstream/" + host
}

func (c *Client) SetRetryGate(gate *retry.Gate) {
	if c == nil {
		return
	}
	c.retryGate = gate
}

func (c *Client) acquireRetry(ctx context.Context) (func(error), time.Duration, error) {
	return c.retryGate.Acquire(ctx, c.retryKey)
}

func (c *Client) setDownlinkAttemptRelease(release func(error)) {
	c.dlAttemptMu.Lock()
	c.dlAttemptRelease = release
	c.dlAttemptMu.Unlock()
}

func (c *Client) releaseDownlinkAttempt(err error) {
	c.dlAttemptMu.Lock()
	release := c.dlAttemptRelease
	c.dlAttemptRelease = nil
	c.dlAttemptMu.Unlock()
	if release != nil {
		release(err)
	}
}

func (c *Client) SessionInfo() SessionInfo { return c.info }

func (c *Client) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	c.stateMu.Lock()
	if c.started {
		c.stateMu.Unlock()
		return nil
	}
	c.ctx, c.cancel = context.WithCancel(ctx)
	c.started = true
	c.resetPending.Store(false)
	runCtx := c.ctx
	c.stateMu.Unlock()

	c.resetUplinkContext(runCtx)

	c.fastAttempt.Store(true)
	c.downlinkUp.Store(false)
	c.downlinkUpOnce = sync.Once{}
	c.downlinkUpCh = make(chan struct{})
	c.httpClient.CloseIdleConnections()
	select {
	case <-c.netWake:
	default:
	}

	c.wg.Add(1)
	go c.runDownlink(runCtx, c.ctx)
	c.wg.Add(1)
	go c.sendLoop(runCtx, c.ctx)
	c.wg.Add(1)
	go c.ackLoop(runCtx, c.ctx)
	for _, decoy := range c.profile.DecoyRequests {
		spec := decoy
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			c.runDecoy(runCtx, spec)
		}()
	}
	return nil
}

func (c *Client) Stop(ctx context.Context) error {
	c.stateMu.Lock()
	if !c.started {
		c.stateMu.Unlock()
		return nil
	}
	c.started = false
	cancel := c.cancel
	c.cancel = nil
	c.stateMu.Unlock()

	if cancel != nil {
		cancel()
	}
	c.cancelDownlink()
	c.cancelUplink()

	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()
	if ctx == nil {
		<-done
	} else {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	c.httpClient.CloseIdleConnections()
	return nil
}

func (c *Client) Close() error { return c.Stop(context.Background()) }

func (c *Client) ResetPools() {
	if c == nil {
		return
	}
	c.fastAttempt.Store(true)
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
}

func (c *Client) transportContext() context.Context {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.ctx == nil {
		return context.Background()
	}
	return c.ctx
}

func (c *Client) Send(ctx context.Context, data []byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(data) == 0 {
		return nil
	}
	if len(data) > c.MaxMessageSize() {
		return fmt.Errorf("httpstream: message too large (%d > %d)", len(data), c.MaxMessageSize())
	}
	c.stateMu.Lock()
	started := c.started
	c.stateMu.Unlock()
	if !started {
		return fmt.Errorf("%w: httpstream: client is not started", transport.ErrTransportReset)
	}
	cp := append([]byte(nil), data...)
	msg := outboundMsg{data: cp, done: make(chan error, 1)}

	idle.Observe(int64(len(cp)), 0)

	c.pendingSends.Add(1)
	defer c.pendingSends.Add(-1)
	if c.profile.ImmediateOnUplink {
		c.noteWake()
	}

	tctx := c.transportContext()
	select {
	case c.sendCh <- msg:
	case <-ctx.Done():
		return ctx.Err()
	case <-tctx.Done():
		return fmt.Errorf("%w: httpstream: transport stopped", transport.ErrTransportReset)
	}

	if c.profile.UplinkPipelining {
		return nil
	}

	timer := time.NewTimer(sendAckTimeout)
	defer timer.Stop()
	select {
	case err := <-msg.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-tctx.Done():
		return fmt.Errorf("%w: httpstream: transport stopped", transport.ErrTransportReset)
	case <-timer.C:
		return fmt.Errorf("%w: httpstream: uplink ack timeout", transport.ErrTransportReset)
	}
}

func (c *Client) Receive(ctx context.Context) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tctx := c.transportContext()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-tctx.Done():
		return nil, tctx.Err()
	case item := <-c.recvCh:
		if item.err != nil {
			if errors.Is(item.err, transport.ErrTransportReset) {

				c.clearReset()
			}
			return nil, item.err
		}
		c.bytesDelivered.Add(int64(len(item.data)))
		idle.Observe(0, int64(len(item.data)))
		return item.data, nil
	}
}

func (c *Client) MaxMessageSize() int   { return c.cfg.MaxMessageSize }
func (c *Client) BytesDelivered() int64 { return c.bytesDelivered.Load() }
func (c *Client) BytesAcked() int64     { return c.bytesAcked.Load() }

func (c *Client) NotifyNetworkChanged() {
	now := time.Now().UnixNano()

	if netpolicy.Debounced(c.lastNetChange.Load(), now) {
		return
	}
	c.lastNetChange.Store(now)

	c.fastAttempt.Store(true)
	if netpolicy.Busy(c.lastDataAt.Load(), now) {
		c.httpClient.CloseIdleConnections()
		if c.logger != nil {
			c.logger.Debug("httpstream: network changed during active transfer; keeping the live downlink")
		}
		return
	}

	c.cancelDownlink()
	c.noteWake()
	select {
	case c.netWake <- struct{}{}:
	default:
	}

	c.httpClient.CloseIdleConnections()

	if c.dialGate != nil {
		c.dialGate.reset()
	}
	if c.logger != nil {
		c.logger.Info("httpstream: network changed, reconnecting downlink")
	}
}

func (c *Client) resetUplinkContext(parent context.Context) {
	if parent == nil {
		parent = context.Background()
	}
	c.ulMu.Lock()
	if c.ulCancel != nil {
		c.ulCancel()
	}
	c.ulCtx, c.ulCancel = context.WithCancel(parent)
	c.ulMu.Unlock()
}

func (c *Client) uplinkContext() context.Context {
	c.ulMu.Lock()
	defer c.ulMu.Unlock()
	if c.ulCtx == nil {
		return context.Background()
	}
	return c.ulCtx
}

func (c *Client) cancelUplink() {
	c.ulMu.Lock()
	cancel := c.ulCancel
	c.ulMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *Client) WalkLayers() []transport.Layer {
	return []transport.Layer{{
		Kind: "pipe", Type: "httpstream", Engine: "shttps", Name: "httpstream", Snapshot: c.ctr.Snapshot(),
	}}
}

func (c *Client) nextSequence() (uint32, uint64) {
	c.seqMu.Lock()
	defer c.seqMu.Unlock()
	seq := c.nextUplinkSeq
	c.nextUplinkSeq++
	return c.epoch.Load(), seq
}

func (c *Client) resetUplinkSequence() {
	c.seqMu.Lock()
	c.epoch.Add(1)
	c.nextUplinkSeq = 1
	c.seqMu.Unlock()
	c.clearPendingFrames()
}

func (c *Client) registerFrame(frame *uplinkFrame) {
	if frame == nil {
		return
	}
	c.frameMu.Lock()
	if c.frames == nil {
		c.frames = make(map[uint64]*uplinkFrame)
	}
	if len(c.frames) >= uplinkMaxFrames {

		var oldest uint64
		for seq := range c.frames {
			if oldest == 0 || seq < oldest {
				oldest = seq
			}
		}
		delete(c.frames, oldest)
	}
	c.frames[frame.seq] = frame
	c.frameMu.Unlock()
}

func (c *Client) unregisterFrame(seq uint64) {
	c.frameMu.Lock()
	delete(c.frames, seq)
	c.frameMu.Unlock()
}

func (c *Client) frameFor(seq uint64) *uplinkFrame {
	c.frameMu.Lock()
	defer c.frameMu.Unlock()
	return c.frames[seq]
}

func (c *Client) clearPendingFrames() {
	c.frameMu.Lock()
	c.frames = make(map[uint64]*uplinkFrame)
	c.frameMu.Unlock()
}

func (c *Client) retransmitMissing(ctx context.Context, seq uint64) {
	frame := c.frameFor(seq)
	if frame == nil {
		return
	}
	if !frame.allowResend(time.Now()) {
		return
	}
	select {
	case c.sendCh <- outboundMsg{resend: frame}:
	case <-ctx.Done():
	default:
		if c.logger != nil {
			c.logger.Debug("httpstream: retransmit queue full, deferring seq ", seq)
		}
	}
}

func (c *Client) signalReset(reason error) {
	if reason == nil {
		reason = errors.New("connection lost")
	}
	if !c.resetPending.CompareAndSwap(false, true) {
		return
	}
	dropped := 0
drain:
	for {
		select {
		case item := <-c.recvCh:
			if item.err != nil {
				continue
			}
			dropped++
		default:
			break drain
		}
	}
	if dropped > 0 && c.logger != nil {
		c.logger.Warn("httpstream: dropped ", dropped, " stale messages of the previous epoch")
	}
	resetErr := fmt.Errorf("%w: httpstream: %v", transport.ErrTransportReset, reason)
	select {
	case c.recvCh <- recvItem{err: resetErr}:
	case <-c.transportContext().Done():
	}
}

func (c *Client) clearReset() { c.resetPending.Store(false) }

func (c *Client) noteWake() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *Client) cancelDownlink() {
	c.dlMu.Lock()
	cancel := c.dlCancel
	c.dlMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *Client) setDownlinkCancel(cancel context.CancelFunc) {
	c.dlMu.Lock()
	c.dlCancel = cancel
	c.dlMu.Unlock()
}

func (c *Client) clearDownlinkCancel() {
	c.dlMu.Lock()
	c.dlCancel = nil
	c.dlMu.Unlock()
}

func resolveOutbound(msg outboundMsg, err error) {
	if msg.done == nil {
		return
	}
	select {
	case msg.done <- err:
	default:
	}
}

func (c *Client) sendLoop(ctx context.Context, _ context.Context) {
	defer c.wg.Done()

	var batch []outboundMsg
	var batchBytes int
	window := c.profile.UplinkBatchWindow
	timer := time.NewTimer(window)
	if !timer.Stop() {
		<-timer.C
	}
	running := false

	stopTimer := func() {
		if !running {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		running = false
	}

	maxInflight := c.profile.MaxUplinkInflight
	if maxInflight <= 0 {
		maxInflight = 1
	}
	slots := make(chan struct{}, maxInflight)

	resendSlots := maxInflight / 2
	if resendSlots < 1 {
		resendSlots = 1
	}
	resendLimiter := make(chan struct{}, resendSlots)
	var sendWG sync.WaitGroup

	acquire := func() bool {
		select {
		case slots <- struct{}{}:
			return true
		case <-ctx.Done():
			return false
		}
	}
	acquireResend := func() bool {
		select {
		case slots <- struct{}{}:
			select {
			case resendLimiter <- struct{}{}:
				return true
			case <-ctx.Done():
				<-slots
				return false
			}
		case <-ctx.Done():
			return false
		}
	}
	releaseResend := func() {
		<-resendLimiter
		<-slots
	}
	fail := func(msgs []outboundMsg) {
		err := fmt.Errorf("%w: httpstream: transport stopped", transport.ErrTransportReset)
		for _, msg := range msgs {
			resolveOutbound(msg, err)
		}
	}

	flush := func() {
		if len(batch) == 0 {
			stopTimer()
			return
		}
		stopTimer()

		if false && !c.downlinkUp.Load() && !c.waitDownlinkForUplink(ctx) {
			fail(batch)
			batch = nil
			batchBytes = 0
			return
		}

		if !acquire() {
			fail(batch)
			batch = nil
			batchBytes = 0
			return
		}
		messages := make([][]byte, len(batch))
		useful := 0
		for i := range batch {
			messages[i] = batch[i].data
			useful += len(batch[i].data)
		}
		epoch, seq := c.nextSequence()
		payloadSize := 0
		for _, msg := range messages {
			payloadSize += 4 + len(msg)
		}
		pad := c.profile.Padding.PadLen(frameHeaderSize+payloadSize) + c.profile.UplinkPad(frameHeaderSize+payloadSize)
		frame := encodeFrameMagic(c.profile.frameMagicBytes(), frameData, c.sid, epoch, seq,
			c.downlinkCursor.Load(), messages, pad)
		pending := batch
		batch = nil
		batchBytes = 0

		record := &uplinkFrame{seq: seq, wire: frame, useful: useful, messages: len(messages)}
		record.noteSent()
		c.registerFrame(record)

		sendWG.Add(1)
		go func() {
			defer sendWG.Done()
			defer func() { <-slots }()
			err := c.sendUplinkFrameRecord(ctx, record, seq, frame, useful, len(messages))
			if err == nil {
				c.unregisterFrame(seq)
			}
			for _, msg := range pending {
				resolveOutbound(msg, err)
			}
			if err != nil {

				if c.downlinkUp.Load() {
					c.signalReset(err)
				} else if c.logger != nil {
					c.logger.Warn("httpstream: cold-start uplink failed: ", err)
				}
			}
		}()
	}

	resend := func(frame *uplinkFrame) {
		if frame == nil {
			return
		}
		if !acquireResend() {
			return
		}
		frame.noteSent()
		sendWG.Add(1)
		go func() {
			defer sendWG.Done()
			defer releaseResend()
			err := c.sendUplinkFrameRecord(ctx, frame, frame.seq, frame.wire, frame.useful, frame.messages)
			if err != nil && c.logger != nil {
				c.logger.Debug("httpstream: uplink retransmit failed for seq ", frame.seq, ": ", err)
			}
		}()
	}

	defer func() {
		stopTimer()
		sendWG.Wait()
		fail(batch)
		batch = nil
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			running = false
			flush()
		case msg := <-c.sendCh:
			if msg.resend != nil {
				resend(msg.resend)
				continue
			}
			batch = append(batch, msg)
			batchBytes += len(msg.data)
			if len(batch) == 1 && !running {
				timer.Reset(c.nextWindow())
				running = true
			}
			if batchBytes >= c.profile.MaxUplinkBatchBytes {
				flush()
			}
		}
	}
}

func (c *Client) nextWindow() time.Duration {
	base := c.profile.UplinkBatchWindow
	if !c.profile.UplinkPipelining {
		return base
	}
	ceiling := base * 8
	if ceiling > 120*time.Millisecond {
		ceiling = 120 * time.Millisecond
	}
	if ceiling <= base {
		return base
	}
	queued := len(c.sendCh)
	if queued == 0 {
		return base
	}
	steps := (ceiling - base) / (base / 2)
	if steps <= 0 {
		return base
	}
	grown := base + time.Duration(queued)*base/2
	if grown > ceiling {
		grown = ceiling
	}
	return grown
}

func (c *Client) waitDownlinkForUplink(ctx context.Context) bool {
	if c.downlinkUp.Load() {
		return true
	}
	budget := uplinkColdStartWait
	timer := time.NewTimer(budget)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-c.downlinkReady():
		return true
	case <-timer.C:

		if c.logger != nil {
			c.logger.Debug("httpstream: uplink proceeded without a live downlink after ", budget)
		}
		return true
	}
}

func (c *Client) sendUplinkFrame(ctx context.Context, seq uint64, frame []byte, useful, messages int) error {
	return c.sendUplinkFrameRecord(ctx, nil, seq, frame, useful, messages)
}

func (c *Client) sendUplinkFrameRecord(ctx context.Context, record *uplinkFrame, seq uint64, frame []byte, useful, messages int) error {
	spec, path := c.profile.nextSpec(c.profile.UplinkSpecs)
	method := strings.TrimSpace(spec.Method)
	if method == "" {
		method = http.MethodPost
	}
	target, err := c.buildURL(spec, path, c.downlinkCursor.Load(), seq, false)
	if err != nil {
		return fmt.Errorf("%w: httpstream: %v", transport.ErrTransportReset, err)
	}
	contentType, body, err := spec.WrapUplinkBody(frame)
	if err != nil {
		return fmt.Errorf("%w: httpstream: %v", transport.ErrTransportReset, err)
	}
	token, err := signSessionToken(c.cfg.Secret, c.info, time.Now(), c.cfg.TokenTTL)
	if err != nil {
		return fmt.Errorf("%w: httpstream: %v", transport.ErrTransportReset, err)
	}

	attempts := c.cfg.MaxUplinkRetries + 1
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		release := func(error) {}
		if attempt > 0 && !c.profile.UplinkPipelining {

			var waitErr error
			release, _, waitErr = c.acquireRetry(ctx)
			if waitErr != nil {
				return waitErr
			}
		}
		outcome, err := c.attemptUplink(ctx, record, spec, method, target, contentType, body, token, seq, useful, messages, attempt)
		release(outcome)
		if err == nil {
			return nil
		}
		if record != nil && record.delivered.Load() {

			return nil
		}
		var retryErr *uplinkRetry
		if errors.As(err, &retryErr) {
			lastErr = retryErr.err
			continue
		}
		return err
	}
	return fmt.Errorf("%w: httpstream: uplink failed: %v", transport.ErrTransportReset, lastErr)
}

type uplinkRetry struct{ err error }

func (e *uplinkRetry) Error() string { return e.err.Error() }
func (e *uplinkRetry) Unwrap() error { return e.err }

func (c *Client) attemptUplink(
	ctx context.Context,
	record *uplinkFrame,
	spec RequestSpec,
	method, target, contentType string,
	body []byte,
	token string,
	seq uint64,
	useful, messages, attempt int,
) (outcome error, err error) {
	baseCtx := c.uplinkContext()
	if baseErr := baseCtx.Err(); baseErr != nil {
		return baseErr, baseErr
	}
	budget := httpRequestLimit
	if c.profile.UplinkAttemptTimeout > 0 {

		budget = c.profile.UplinkAttemptTimeout
	}
	if c.fastAttempt.Load() {
		budget = transport.AttemptTimeout(attempt, budget)
	}
	reqCtx, cancel := context.WithTimeout(baseCtx, budget)
	defer cancel()
	req, reqErr := http.NewRequestWithContext(reqCtx, method, target, bytes.NewReader(body))
	if reqErr != nil {
		err = fmt.Errorf("%w: httpstream: %v", transport.ErrTransportReset, reqErr)
		return err, err
	}
	c.applyStealthHeaders(req, stealth.NavFetch)
	for key, value := range spec.Headers {
		req.Header.Set(key, ExpandTemplate(value, c.placeholders(c.downlinkCursor.Load(), seq)))
	}
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "*/*")
	}
	if req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", c.fp.UA)
	}
	if contentType != "" && (spec.ContentType != "" || req.Header.Get("Content-Type") == "") {
		req.Header.Set("Content-Type", contentType)
	}
	if tokenErr := c.profile.applySessionToken(req, token); tokenErr != nil {
		err = fmt.Errorf("%w: httpstream: %v", transport.ErrTransportReset, tokenErr)
		return err, err
	}

	resp, doErr := c.httpClient.Do(req)
	if doErr != nil {
		if ctx.Err() != nil {
			return ctx.Err(), ctx.Err()
		}
		if record != nil && record.delivered.Load() {

			return nil, nil
		}

		if utlsdial.HandshakeTimeout(doErr) || !c.downlinkUp.Load() {
			if !c.waitHandshakeRetry(ctx, attempt+1) {
				return ctx.Err(), ctx.Err()
			}
			return doErr, &uplinkRetry{err: doErr}
		}
		if !c.waitRetry(ctx, attempt) {
			return ctx.Err(), ctx.Err()
		}
		return doErr, &uplinkRetry{err: doErr}
	}
	ack := strings.TrimSpace(resp.Header.Get(c.profile.AckHeader))
	nack := ""
	if c.profile.NackHeader != "" {
		nack = strings.TrimSpace(resp.Header.Get(c.profile.NackHeader))
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if seq > 0 {
			got, ackErr := strconv.ParseUint(ack, 10, 64)
			if ackErr != nil || got != seq {
				statusErr := fmt.Errorf("httpstream: uplink ack mismatch (got %q, want %d)", ack, seq)
				if c.profile.UplinkPipelining {

					if !c.waitRetry(ctx, attempt) {
						return ctx.Err(), ctx.Err()
					}
					return statusErr, &uplinkRetry{err: statusErr}
				}
				err = fmt.Errorf("%w: %v", transport.ErrTransportReset, statusErr)
				return err, err
			}
		}
		c.ctr.NetworkSent.Add(int64(len(body)))
		if useful > 0 && (record == nil || !record.resent()) {

			c.ctr.UsefulSent.Add(int64(useful))
			c.ctr.MessagesSent.Add(int64(messages))
			c.ctr.FramesSent.Add(1)
			c.bytesAcked.Add(int64(useful))
		}
		c.handleUplinkHint(ctx, seq, ack, nack)
		if record != nil {
			record.delivered.Store(true)
		}
		return nil, nil
	}
	statusErr := fmt.Errorf("httpstream: uplink status %d", resp.StatusCode)
	if resp.StatusCode >= 400 && resp.StatusCode < 500 {
		err = fmt.Errorf("%w: %v", transport.ErrTransportReset, statusErr)
		return err, err
	}
	if !c.waitRetry(ctx, attempt) {
		return ctx.Err(), ctx.Err()
	}
	return statusErr, &uplinkRetry{err: statusErr}
}

func (c *Client) handleUplinkHint(ctx context.Context, seq uint64, ack, nack string) {
	if seq > 0 {

		c.unregisterFrame(seq)
	}
	if nack == "" {
		return
	}
	missing, err := strconv.ParseUint(nack, 10, 64)
	if err != nil || missing == 0 {
		return
	}
	if missing >= seq {

		return
	}
	c.retransmitMissing(ctx, missing)
}

func (c *Client) waitRetry(ctx context.Context, attempt int) bool {
	delay := time.Duration(50*(attempt+1)) * time.Millisecond
	if c.fastAttempt.Load() {

		delay = transport.FastRetryDelay
	}
	if delay > time.Second {
		delay = time.Second
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(delay):
		return true
	}
}

func (c *Client) waitHandshakeRetry(ctx context.Context, streak int) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(netpolicy.HandshakeBackoff(streak)):
		return true
	}
}

func (c *Client) sleepNetWake(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (c *Client) applyStealthHeaders(req *http.Request, kind stealth.RequestKind) {
	if req == nil || c.cfg.Stealth == nil {
		return
	}
	if err := c.cfg.Stealth.ApplyHeaders(req, kind); err != nil && c.logger != nil {
		c.logger.Debug("httpstream: stealth headers: ", err)
	}
}

func (c *Client) applyShapedHeaders(req *http.Request, spec RequestSpec, values PlaceholderValues, token string) error {
	for key, value := range spec.Headers {
		req.Header.Set(key, ExpandTemplate(value, values))
	}
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "application/octet-stream")
	}
	if req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", c.fp.UA)
	}
	return c.profile.applySessionToken(req, token)
}

func (c *Client) buildURL(spec RequestSpec, path string, cursor, seq uint64, withCursor bool) (string, error) {
	values := c.placeholders(cursor, seq)
	expanded := ExpandTemplate(path, values)
	if !strings.HasPrefix(expanded, "/") {
		expanded = "/" + expanded
	}
	base := strings.TrimRight(c.cfg.BaseURL, "/")
	u, err := url.Parse(base + expanded)
	if err != nil {
		return "", err
	}
	q := u.Query()
	for key, list := range spec.Query {
		for _, value := range list {
			q.Add(key, ExpandTemplate(value, values))
		}
	}
	if withCursor {
		switch c.profile.CursorPlacement {
		case CursorQuery:
			q.Set(cursorQueryParam, strconv.FormatUint(cursor, 10))
		case CursorHeader:

		case CursorNone:

		}
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func (c *Client) applyCursor(req *http.Request, cursor uint64) {
	if req == nil {
		return
	}
	if c.profile.CursorPlacement == CursorHeader {
		req.Header.Set(cursorHeaderName, strconv.FormatUint(cursor, 10))
	}
}

func (c *Client) runDownlink(ctx context.Context, _ context.Context) {
	defer c.wg.Done()

	base := c.cfg.ReconnectDelay
	delay := base
	handshakeStreak := 0
	recovering := false
	for {
		if ctx.Err() != nil {
			return
		}

		release := func(error) {}
		if recovering {
			var waitErr error
			release, _, waitErr = c.acquireRetry(ctx)
			if waitErr != nil {
				return
			}
		}
		started := time.Now()
		c.setDownlinkAttemptRelease(release)
		err := c.downlinkOnce(ctx)

		c.releaseDownlinkAttempt(err)
		release(err)
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			c.markDownlinkUp()
			recovering = false
			handshakeStreak = 0
			if time.Since(started) >= defaultStableSessionLifetime {
				delay = base
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Millisecond):
			}
			continue
		}
		recovering = true

		if errors.Is(err, context.Canceled) && ctx.Err() == nil {
			if c.logger != nil {
				c.logger.Debug("httpstream: downlink cancelled; reconnecting")
			}
			delay = base
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Millisecond):
			}
			continue
		}

		if !isFatalDownlink(err) {
			if utlsdial.HandshakeTimeout(err) {

				handshakeStreak++
				wait := netpolicy.HandshakeBackoff(handshakeStreak)
				if c.logger != nil {
					c.logger.Warn("httpstream: tls handshake timed out (", handshakeStreak, " in a row), backing off ", wait)
				}
				if !c.sleepNetWake(ctx, wait) {
					return
				}
				delay = netpolicy.HandshakeTimeoutBase
				continue
			}
			if c.logger != nil {
				c.logger.Warn("httpstream: downlink interrupted, resuming from cursor ",
					c.downlinkCursor.Load(), ": ", err)
			}
			wait := delay + time.Duration(mrand.Int64N(int64(delay/4)+1))
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-c.netWake:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				delay = base
				continue
			case <-timer.C:
			}
			delay *= 2
			if delay > c.cfg.ReconnectMax {
				delay = c.cfg.ReconnectMax
			}
			continue
		}

		if !c.downlinkUp.Load() {

			if c.logger != nil {
				c.logger.Warn("httpstream: cold-start downlink failed, retrying in ", delay, ": ", err)
			}
			wait := delay + time.Duration(mrand.Int64N(int64(delay/4)+1))
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-c.netWake:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				delay = base
				continue
			case <-timer.C:
			}
			delay *= 2
			if delay > c.cfg.ReconnectMax {
				delay = c.cfg.ReconnectMax
			}
			continue
		}

		c.signalReset(err)
		if c.logger != nil {
			c.logger.Warn("httpstream: downlink lost, reconnecting in ", delay, ": ", err)
		}
		handshakeStreak = 0
		wait := delay + time.Duration(mrand.Int64N(int64(delay/4)+1))
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-c.netWake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			delay = base
			continue
		case <-timer.C:
		}
		delay *= 2
		if delay > c.cfg.ReconnectMax {
			delay = c.cfg.ReconnectMax
		}
	}
}

func (c *Client) downlinkOnce(ctx context.Context) error {
	if c.profile.DownlinkMode == DownlinkChunkedPoll {
		return c.downlinkPoll(ctx)
	}
	return c.downlinkStream(ctx)
}

func (c *Client) planRangeSpan() {
	if len(c.profile.RangeChunks) == 0 {
		c.rangeEnd.Store(0)
		return
	}
	span := int64(c.profile.NextRangeChunk())
	if span <= 0 {
		span = int64(c.profile.MaxStreamBytes)
	}
	start := c.rangeOff.Load()
	end := start + span - 1
	c.resourceMu.Lock()
	total := c.rangeTotal
	c.resourceMu.Unlock()
	if total > 0 && end >= total {
		end = total - 1
	}
	c.rangeEnd.Store(end)
}

func (c *Client) advanceRange(bytes int64) {
	if bytes <= 0 {
		return
	}
	c.rangeOff.Add(bytes)
}

func (c *Client) downlinkStream(ctx context.Context) error {
	c.rotateResourceIfNeeded()
	spec, path := c.profile.nextSpec(c.profile.DownlinkSpecs)
	method := strings.TrimSpace(spec.Method)
	if method == "" {
		method = http.MethodGet
	}
	cursor := c.downlinkCursor.Load()
	c.planRangeSpan()
	target, err := c.buildURL(spec, path, cursor, 0, true)
	if err != nil {
		return err
	}
	token, err := signSessionToken(c.cfg.Secret, c.info, time.Now(), c.cfg.TokenTTL)
	if err != nil {
		return err
	}

	streamCtx, cancel := context.WithCancel(ctx)
	c.setDownlinkCancel(cancel)
	defer func() {
		c.clearDownlinkCancel()
		cancel()
	}()

	req, err := http.NewRequestWithContext(streamCtx, method, target, nil)
	if err != nil {
		return err
	}
	c.applyStealthHeaders(req, stealth.NavFetch)
	values := c.placeholders(cursor, 0)
	if err := c.applyShapedHeaders(req, spec, values, token); err != nil {
		return err
	}
	c.applyCursor(req, cursor)

	headersCtx, cancelHeaders := context.WithCancel(streamCtx)
	defer cancelHeaders()
	var headersFired atomic.Bool
	headerTimer := time.AfterFunc(downlinkHeadersTimeout, func() {
		headersFired.Store(true)
		cancelHeaders()
	})
	defer headerTimer.Stop()
	req = req.WithContext(headersCtx)

	resp, err := c.httpClient.Do(req)
	headerTimer.Stop()
	if err != nil {
		if headersFired.Load() && streamCtx.Err() == nil {
			return fmt.Errorf("httpstream: downlink headers timeout after %s", downlinkHeadersTimeout)
		}
		return err
	}

	c.releaseDownlinkAttempt(nil)
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		err := fmt.Errorf("httpstream: downlink status %d", resp.StatusCode)
		if resp.StatusCode >= 400 && resp.StatusCode < 500 {

			return fatal(err)
		}
		return err
	}
	c.markDownlinkUp()

	var rotating atomic.Bool
	duration := time.AfterFunc(c.profile.MaxStreamDuration, func() {
		rotating.Store(true)
		cancel()
	})
	defer duration.Stop()

	var idleFired atomic.Bool
	idle := time.AfterFunc(c.cfg.ReadIdleTimeout, func() {
		idleFired.Store(true)
		cancel()
	})
	defer idle.Stop()

	budget := c.profile.MaxStreamBytes
	throttle := newMediaThrottle(c.profile.MaxMediaRateBps)
	for {
		frame, wire, err := readFrameMagic(c.profile.frameMagicBytes(), resp.Body, c.profile.maxWireFrame())
		if err != nil {
			switch {
			case rotating.Load():
				return nil
			case idleFired.Load():

				return fmt.Errorf("httpstream: downlink idle timeout after %s", c.cfg.ReadIdleTimeout)
			case ctx.Err() != nil:
				return ctx.Err()
			case errors.Is(err, io.EOF):
				return nil
			default:
				return err
			}
		}
		idle.Reset(c.cfg.ReadIdleTimeout)
		budget -= wire
		c.ctr.NetworkRecv.Add(int64(wire))

		delivered := framePayloadLen(frame.Messages)
		if err := c.handleDownlinkFrame(frame); err != nil {
			return err
		}
		c.advanceRange(int64(delivered))
		if throttle != nil && !c.sleepNetWake(ctx, throttle.delay(int(delivered))) {
			return ctx.Err()
		}
		if budget <= 0 {
			if gap := c.profile.NextRangeGap(); gap > 0 {
				if !c.sleepNetWake(ctx, gap) {
					return ctx.Err()
				}
			}
			return nil
		}
	}
}

func (c *Client) downlinkPoll(ctx context.Context) error {
	first := true
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !first {
			c.pause(ctx)
		}
		first = false

		idle, err := c.pollOnce(ctx)
		if err != nil {
			return err
		}
		if !idle && c.profile.ImmediateOnUplink && c.pendingSends.Load() > 0 {
			continue
		}
	}
}

func (c *Client) pollOnce(ctx context.Context) (bool, error) {
	spec, path := c.profile.nextSpec(c.profile.DownlinkSpecs)
	method := strings.TrimSpace(spec.Method)
	if method == "" {
		method = http.MethodGet
	}
	cursor := c.downlinkCursor.Load()
	target, err := c.buildURL(spec, path, cursor, 0, true)
	if err != nil {
		return false, err
	}
	token, err := signSessionToken(c.cfg.Secret, c.info, time.Now(), c.cfg.TokenTTL)
	if err != nil {
		return false, err
	}

	pollTimeout := c.profile.PollHold + c.cfg.ReadIdleTimeout
	if pollTimeout < requestTimeout {
		pollTimeout = requestTimeout
	}

	if c.fastAttempt.Load() {
		pollTimeout = transport.AttemptTimeout(0, pollTimeout)
	}
	timeoutCtx, timeoutCancel := context.WithTimeout(ctx, pollTimeout)
	defer timeoutCancel()
	pollCtx, cancel := context.WithCancel(timeoutCtx)
	c.setDownlinkCancel(cancel)
	defer func() {
		c.clearDownlinkCancel()
		cancel()
	}()
	req, err := http.NewRequestWithContext(pollCtx, method, target, nil)
	if err != nil {
		return false, err
	}
	c.applyStealthHeaders(req, stealth.NavFetch)
	c.planRangeSpan()
	if err := c.applyShapedHeaders(req, spec, c.placeholders(cursor, 0), token); err != nil {
		return false, err
	}
	c.applyCursor(req, cursor)

	headersCtx, cancelHeaders := context.WithCancel(pollCtx)
	defer cancelHeaders()
	var headersFired atomic.Bool
	headerTimer := time.AfterFunc(downlinkHeadersTimeout, func() {
		headersFired.Store(true)
		cancelHeaders()
	})
	defer headerTimer.Stop()
	req = req.WithContext(headersCtx)

	resp, err := c.httpClient.Do(req)
	headerTimer.Stop()
	if err != nil {
		if headersFired.Load() && pollCtx.Err() == nil {
			return false, fmt.Errorf("httpstream: poll headers timeout after %s", downlinkHeadersTimeout)
		}
		return false, err
	}

	c.markDownlinkUp()

	c.releaseDownlinkAttempt(nil)
	c.fastAttempt.Store(false)
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return true, nil
	}
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return false, fmt.Errorf("httpstream: poll status %d", resp.StatusCode)
	}

	delivered := false
	for {
		frame, wire, err := readFrameMagic(c.profile.frameMagicBytes(), resp.Body, c.profile.maxWireFrame())
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return delivered, err
			}
			return delivered, err
		}
		c.ctr.NetworkRecv.Add(int64(wire))
		before := c.downlinkCursor.Load()
		if err := c.handleDownlinkFrame(frame); err != nil {
			return delivered, err
		}
		if c.downlinkCursor.Load() > before {
			delivered = true
		}
	}
	return !delivered, nil
}

func (c *Client) handleDownlinkFrame(frame decodedFrame) error {
	if frame.SessionID != c.sid {
		return fatal(fmt.Errorf("httpstream: downlink session mismatch"))
	}
	if err := c.observeServerGeneration(frame.Epoch); err != nil {
		return err
	}
	switch frame.Kind {
	case frameKeepAlive:

		c.lastDataAt.Store(time.Now().UnixNano())
		return nil
	case frameClose:
		return fatal(errPeerClosed)
	case frameEpochReset:

		c.genResetPending.Store(true)
		c.resetUplinkSequence()
		c.downlinkNext.Store(1)
		c.downlinkCursor.Store(0)
		c.clearReset()
		return fatal(fmt.Errorf("httpstream: server requested epoch reset"))
	case frameData:
		return c.deliverDownlink(frame)
	default:
		return fatal(fmt.Errorf("httpstream: unexpected downlink frame kind %d", frame.Kind))
	}
}

func (c *Client) observeServerGeneration(epoch uint32) error {
	if epoch == 0 {
		return nil
	}
	if !c.genBound.Load() || c.genResetPending.Swap(false) {
		c.serverGen.Store(epoch)
		c.genBound.Store(true)
		return nil
	}
	previous := c.serverGen.Load()
	if previous == epoch {
		return nil
	}
	c.serverGen.Store(epoch)
	c.resetUplinkSequence()
	c.downlinkNext.Store(1)
	c.downlinkCursor.Store(0)
	return fatal(fmt.Errorf("httpstream: server session restarted"))
}

func (c *Client) deliverDownlink(frame decodedFrame) error {
	if frame.Seq == 0 {
		return fatal(fmt.Errorf("httpstream: downlink frame without sequence"))
	}
	expected := c.downlinkNext.Load()
	if frame.Seq < expected {
		return nil
	}
	if frame.Seq > expected {
		return fatal(fmt.Errorf("httpstream: downlink gap (got %d, want %d)", frame.Seq, expected))
	}
	for _, msg := range frame.Messages {

		select {
		case c.recvCh <- recvItem{data: msg}:
		case <-c.transportContext().Done():
			return context.Canceled
		}
	}
	c.downlinkCursor.Store(frame.Seq)
	c.downlinkNext.Store(frame.Seq + 1)
	c.ctr.UsefulRecv.Add(int64(framePayloadLen(frame.Messages)))
	c.ctr.MessagesRecv.Add(int64(len(frame.Messages)))
	c.ctr.FramesRecv.Add(1)
	c.lastDataAt.Store(time.Now().UnixNano())
	c.clearReset()
	c.noteDownlinkProgress(framePayloadLen(frame.Messages))
	return nil
}

func framePayloadLen(messages [][]byte) int {
	total := 0
	for _, msg := range messages {
		total += len(msg)
	}
	return total
}

type mediaThrottle struct {
	rate   float64
	budget float64
	last   time.Time
}

func newMediaThrottle(bytesPerSecond int64) *mediaThrottle {
	if bytesPerSecond <= 0 {
		return nil
	}
	return &mediaThrottle{rate: float64(bytesPerSecond), last: time.Now()}
}

func (t *mediaThrottle) delay(bytes int) time.Duration {
	if t == nil || t.rate <= 0 || bytes <= 0 {
		return 0
	}
	now := time.Now()
	if elapsed := now.Sub(t.last); elapsed > 0 {
		t.budget += elapsed.Seconds() * t.rate
		if ceiling := t.rate; t.budget > ceiling {
			t.budget = ceiling
		}
		t.last = now
	}
	t.budget -= float64(bytes)
	if t.budget >= 0 {
		return 0
	}
	wait := time.Duration(-t.budget / t.rate * float64(time.Second))
	t.budget = 0
	t.last = now.Add(wait)
	return wait
}

func (c *Client) pause(ctx context.Context) {
	d := c.profile.IdlePauseMin
	if c.profile.IdlePauseMax > d {
		d += time.Duration(mrand.Int64N(int64(c.profile.IdlePauseMax - d)))
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	if c.profile.ImmediateOnUplink {
		select {
		case <-ctx.Done():
		case <-timer.C:
		case <-c.wake:
		}
		return
	}
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func jitterDuration(d time.Duration) time.Duration {
	if d <= 0 {
		return d
	}
	return d + time.Duration(mrand.Int64N(int64(d/4)+1))
}

func (c *Client) keepAliveEvery(base time.Duration) time.Duration {
	return netpolicy.IdleInterval(base, idleKeepAliveInterval, deepIdleKeepAliveInterval)
}

func (c *Client) ackLoop(ctx context.Context, _ context.Context) {
	defer c.wg.Done()
	timer := time.NewTimer(jitterDuration(c.keepAliveEvery(c.cfg.AckInterval)))
	defer timer.Stop()
	resetTimer := func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(jitterDuration(c.keepAliveEvery(c.cfg.AckInterval)))
	}
	changes := idle.Current().Changes()
	for {
		select {
		case <-ctx.Done():
			return
		case <-changes:

			changes = idle.Current().Changes()
			resetTimer()
		case <-c.ackUrgent:
			if !c.waitUrgentAckGuard(ctx) {
				return
			}
			drainAckWake(c.ackWake)
			drainAckWake(c.ackUrgent)
			c.sendAck(ctx)
			resetTimer()
		case <-timer.C:
			c.sendAck(ctx)
			resetTimer()
		case <-c.ackWake:
			if c.downlinkAckBytes.Load() >= downlinkAckWatermark {
				if !c.waitUrgentAckGuard(ctx) {
					return
				}
			} else {
				urgent, ok := c.waitNormalAck(ctx)
				if !ok {
					return
				}
				if urgent && !c.waitUrgentAckGuard(ctx) {
					return
				}
			}
			drainAckWake(c.ackWake)
			drainAckWake(c.ackUrgent)
			c.sendAck(ctx)
			resetTimer()
		}
	}
}

func (c *Client) waitNormalAck(ctx context.Context) (urgent bool, ok bool) {
	delay := randomInterval(downlinkAckCoalesceMin, downlinkAckCoalesceMax)
	if interval := downlinkAckMinInterval; interval > 0 {
		if last := c.lastAckAt.Load(); last != 0 {
			remaining := time.Unix(0, last).Add(interval).Sub(time.Now())
			if remaining > delay {
				delay = remaining
			}
		}
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false, false
	case <-c.ackUrgent:
		return true, true
	case <-timer.C:
		return false, true
	}
}

func (c *Client) waitUrgentAckGuard(ctx context.Context) bool {
	last := c.lastAckAt.Load()
	if last == 0 {
		return true
	}
	guard := jitterDuration(downlinkAckUrgentMinInterval)
	remaining := time.Unix(0, last).Add(guard).Sub(time.Now())
	if remaining <= 0 {
		return true
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func randomInterval(min, max time.Duration) time.Duration {
	if max <= min {
		return min
	}
	return min + time.Duration(mrand.Int64N(int64(max-min)+1))
}

func drainAckWake(wake <-chan struct{}) {
	for {
		select {
		case <-wake:
		default:
			return
		}
	}
}

func (c *Client) sendAck(ctx context.Context) {
	c.downlinkAckBytes.Swap(0)
	c.lastAckAt.Store(time.Now().UnixNano())
	if err := c.sendControl(ctx, frameKeepAlive); err != nil && ctx.Err() == nil && c.logger != nil {
		c.logger.Debug("httpstream: keepalive failed: ", err)
	}
}

func (c *Client) noteDownlinkProgress(bytes int) {
	if bytes > 0 {
		c.downlinkAckBytes.Add(int64(bytes))
	}
	urgent := c.downlinkAckBytes.Load() >= downlinkAckWatermark
	wake := c.ackWake
	if urgent {
		wake = c.ackUrgent
	}
	select {
	case wake <- struct{}{}:
	default:
	}
}

func (c *Client) sendControl(ctx context.Context, kind frameKind) error {
	pad := 0
	if kind == frameKeepAlive {
		pad = keepAlivePad(c.profile.Padding)
	}
	frame := encodeFrameMagic(c.profile.frameMagicBytes(), kind, c.sid, c.epoch.Load(), 0, c.downlinkCursor.Load(), nil, pad)
	return c.sendUplinkFrame(ctx, 0, frame, 0, 0)
}

func (c *Client) runDecoy(ctx context.Context, spec DecoySpec) {
	minInterval := spec.IntervalMin
	if minInterval <= 0 {
		minInterval = 15 * time.Second
	}
	maxInterval := spec.IntervalMax
	if maxInterval < minInterval {
		maxInterval = minInterval
	}
	first := true

	ranOnce := false
	for {
		if ctx.Err() != nil {
			return
		}
		if idle.CurrentState() == idle.DeepIdle {

			select {
			case <-ctx.Done():
				return
			case <-idle.Current().Changes():
			}
			if !spec.Once || !ranOnce {
				first = true
			}
			continue
		}

		if first {

			delay := minInterval
			if spec.Once && spec.Delay > 0 {
				delay = spec.Delay
			}
			select {
			case <-ctx.Done():
				return
			case <-c.downlinkReady():
			case <-time.After(delay):
			}
			if spec.Once {
				c.decoyOnce(ctx, spec)
				ranOnce = true
				return
			}
		}
		if !first {
			wait := minInterval
			span := maxInterval - minInterval
			if idle.CurrentState() == idle.Idle {

				wait = idleDecoyMin
				span = idleDecoyMax - idleDecoyMin
			}
			if span > 0 {
				wait += time.Duration(mrand.Int64N(int64(span)))
			}
			select {
			case <-ctx.Done():
				return
			case <-idle.Current().Changes():
				if !spec.Once || !ranOnce {
					first = true
				}
				continue
			case <-time.After(wait):
			}
		}
		first = false
		c.decoyOnce(ctx, spec)
	}
}

func (c *Client) decoyOnce(ctx context.Context, spec DecoySpec) {
	if len(spec.Paths) == 0 {
		return
	}
	path := spec.Paths[mrand.IntN(len(spec.Paths))]
	method := strings.TrimSpace(spec.Method)
	if method == "" {
		method = http.MethodGet
	}
	specCopy := RequestSpec{
		Method:  method,
		Paths:   []string{path},
		Query:   spec.Query,
		Headers: spec.Headers,
	}
	values := c.placeholders(c.downlinkCursor.Load(), 0)
	target, err := c.buildURL(specCopy, path, values.Cursor, 0, false)
	if err != nil {
		return
	}
	var body io.Reader
	contentType := strings.TrimSpace(spec.ContentType)
	if spec.BodyTemplate != "" {
		expanded := ExpandTemplate(spec.BodyTemplate, values)
		body = strings.NewReader(expanded)
		if contentType == "" {
			contentType = "application/json"
		}
	}
	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, method, target, body)
	if err != nil {
		return
	}
	c.applyStealthHeaders(req, stealth.NavFetch)
	for key, value := range spec.Headers {
		req.Header.Set(key, ExpandTemplate(value, values))
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "*/*")
	}
	if req.Header.Get("User-Agent") == "" {
		req.Header.Set("User-Agent", c.fp.UA)
	}
	if spec.WithToken {
		token, tokenErr := signSessionToken(c.cfg.Secret, c.info, time.Now(), c.cfg.TokenTTL)
		if tokenErr == nil {
			if err := c.profile.applySessionToken(req, token); err != nil && c.logger != nil {
				c.logger.Debug("httpstream: decoy token: ", err)
			}
		}
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()
}

var _ transport.Transport = (*Client)(nil)
var _ transport.Telemetry = (*Client)(nil)
