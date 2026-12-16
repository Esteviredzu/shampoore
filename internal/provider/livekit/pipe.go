package livekit

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	mrand "math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"

	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

const (
	maxPacketSize = 12_000

	recvQueueSize = 1024

	publishTimeout = connectTimeout + 5*time.Second

	publishRetryWindow = 2*publishTimeout + 10*time.Second

	warmEnqueueTimeout = 100 * time.Millisecond

	outboundQueueSize = 1024
	maxOutboundBytes  = 4 << 20

	resetDedupWindow = 250 * time.Millisecond
)

var (
	recvOverflowWait = 5 * time.Second
	recvOverflowTick = 10 * time.Millisecond

	publishRetryBackoff    = 250 * time.Millisecond
	publishRetryMaxBackoff = 5 * time.Second

	publishRetryJitterFrac = 0.5

	warmRetryWindow = publishTimeout
)

var publishFunc atomic.Pointer[func(*lksdk.LocalParticipant, []byte, ...lksdk.DataPublishOption) error]

func init() {
	fn := func(local *lksdk.LocalParticipant, data []byte, opts ...lksdk.DataPublishOption) error {
		return local.PublishDataPacket(lksdk.UserData(data), opts...)
	}
	publishFunc.Store(&fn)
}

func currentPublishFunc() func(*lksdk.LocalParticipant, []byte, ...lksdk.DataPublishOption) error {
	if fn := publishFunc.Load(); fn != nil {
		return *fn
	}
	return func(*lksdk.LocalParticipant, []byte, ...lksdk.DataPublishOption) error {
		return errors.New("livekit: publish is not configured")
	}
}

var (
	heartbeatPayload = []byte("LKHB\x00\x01\x02\x03")

	pipeHeartbeatInterval = 3 * time.Second
	pipeHeartbeatTimeout  = 20 * time.Second

	heartbeatPublishTimeout = 5 * time.Second

	noPeerPublishBudget = 5 * time.Second

	idleHeartbeatInterval     = 30 * time.Second
	deepIdleHeartbeatInterval = 60 * time.Second
)

type outboundItem struct {
	data      []byte
	heartbeat bool

	warm bool
	gen  uint64
}

func isHeartbeatPayload(data []byte) bool {
	if bytes.HasPrefix(data, []byte("LKHB")) {
		return true
	}
	return len(data) == len(heartbeatPayload) && bytes.Equal(data, heartbeatPayload)
}

type Pipe struct {
	localMu  sync.RWMutex
	local    *lksdk.LocalParticipant
	topic    string
	remoteID atomic.Pointer[string]

	recvCh  chan []byte
	resetCh chan error

	lastRecv      atomic.Int64
	peerHeartbeat atomic.Bool

	lastSentNs atomic.Int64

	dataSent atomic.Int64
	dataRecv atomic.Int64

	peerPresent atomic.Bool

	adoptFirst atomic.Bool
	deadFired  atomic.Bool

	heartbeatInterval time.Duration
	heartbeatTimeout  time.Duration

	deadMu sync.Mutex
	onDead func()

	onPublishError func(error)
	onWarm         func(error)
	roomConnected  func() bool
	onPeerReset    func()

	resetMu   sync.Mutex
	lastReset time.Time

	errMu   sync.Mutex
	lastErr string

	ready     chan struct{}
	readyOnce sync.Once

	warmOK  atomic.Bool
	warmGen atomic.Uint64

	ctxMu   sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	started atomic.Bool
	closed  chan struct{}

	closedFlag atomic.Bool
	wg         sync.WaitGroup

	bytesSent atomic.Int64
	bytesRecv atomic.Int64
	dropped   atomic.Int64

	outbound      chan outboundItem
	outboundBytes atomic.Int64
	outboundWake  chan struct{}

	sendMu sync.RWMutex

	ctr transport.Counters
}

func newPipe(
	local *lksdk.LocalParticipant,
	topic string,
	remoteID string,
) *Pipe {
	p := &Pipe{
		local:             local,
		topic:             topic,
		recvCh:            make(chan []byte, recvQueueSize),
		resetCh:           make(chan error, 1),
		closed:            make(chan struct{}),
		ready:             make(chan struct{}),
		outbound:          make(chan outboundItem, outboundQueueSize),
		outboundWake:      make(chan struct{}, 1),
		heartbeatInterval: pipeHeartbeatInterval,
		heartbeatTimeout:  pipeHeartbeatTimeout,
	}
	p.lastRecv.Store(time.Now().UnixNano())
	if local != nil {
		p.readyOnce.Do(func() { close(p.ready) })
	}
	if remoteID != "" {
		p.SetRemoteID(remoteID)
	}
	return p
}

func (p *Pipe) Ready() <-chan struct{} {
	if p == nil {
		return nil
	}
	return p.ready
}

func (p *Pipe) SetLastError(err error) {
	if p == nil {
		return
	}
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	p.errMu.Lock()
	p.lastErr = msg
	p.errMu.Unlock()
}

func (p *Pipe) LastError() string {
	if p == nil {
		return ""
	}
	p.errMu.Lock()
	defer p.errMu.Unlock()
	return p.lastErr
}

func (p *Pipe) SetDeadHandler(fn func()) {
	p.deadMu.Lock()
	p.onDead = fn
	p.deadMu.Unlock()
}

func (p *Pipe) SetPublishErrorHandler(fn func(error)) {
	p.deadMu.Lock()
	p.onPublishError = fn
	p.deadMu.Unlock()
}

func (p *Pipe) reportPublishError(err error) {
	if err == nil {
		return
	}
	p.deadMu.Lock()
	fn := p.onPublishError
	p.deadMu.Unlock()
	if fn != nil {
		fn(err)
	}
}

func (p *Pipe) ResetLiveness() {
	p.lastRecv.Store(time.Now().UnixNano())
	p.deadFired.Store(false)
}

func (p *Pipe) noteIncoming() {
	p.lastRecv.Store(time.Now().UnixNano())
}

func (p *Pipe) LastPublishOK() time.Time {
	ns := p.lastSentNs.Load()
	if ns <= 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

func (p *Pipe) isClosed() bool {
	return p != nil && p.closedFlag.Load()
}

func (p *Pipe) SetPeerResetHandler(fn func()) {
	p.deadMu.Lock()
	p.onPeerReset = fn
	p.deadMu.Unlock()
}

func (p *Pipe) firePeerReset() {
	p.deadMu.Lock()
	fn := p.onPeerReset
	p.deadMu.Unlock()
	if fn != nil {
		fn()
	}
}

func (p *Pipe) PeerJoined(id string) bool {
	previous := p.GetRemoteID()
	if previous != "" && previous != id {
		if p.peerPresent.Load() {
			return false
		}

	}
	p.SetRemoteID(id)
	p.peerPresent.Store(true)
	p.ResetLiveness()
	return previous == ""
}

func (p *Pipe) PeerLeft() {
	p.SetRemoteID("")
	p.peerHeartbeat.Store(false)
	p.peerPresent.Store(false)
	p.ResetLiveness()

	p.DrainOutbound()
}

func (p *Pipe) DrainOutbound() int {
	return p.drainOutbound(true)
}

func (p *Pipe) drainOutbound(keepProbes bool) int {
	if p == nil {
		return 0
	}
	dropped := 0
	var probes []outboundItem
	for {
		select {
		case item := <-p.outbound:
			p.outboundBytes.Add(-int64(len(item.data)))
			switch {
			case item.warm && keepProbes:
				probes = append(probes, item)
			case !item.heartbeat:
				dropped++
			}
		default:
			for _, item := range probes {
				select {
				case p.outbound <- item:
					p.outboundBytes.Add(int64(len(item.data)))
				default:
				}
			}
			p.signalOutbound()
			return dropped
		}
	}
}

func (p *Pipe) PeerPresent() bool { return p.peerPresent.Load() }

func (p *Pipe) SetAdoptFirstPacket(enable bool) { p.adoptFirst.Store(enable) }

func (p *Pipe) SignalReset(err error) {
	if err == nil {
		err = io.EOF
	}

	p.resetMu.Lock()
	if len(p.resetCh) > 0 {
		p.resetMu.Unlock()
		return
	}
	if !p.lastReset.IsZero() && time.Since(p.lastReset) < resetDedupWindow {
		p.resetMu.Unlock()
		return
	}
	p.lastReset = time.Now()
	p.resetMu.Unlock()

	p.DrainIncoming()
	select {
	case p.resetCh <- err:
	default:
	}
}

func (p *Pipe) DrainIncoming() {
	for {
		select {
		case <-p.recvCh:
		default:
			return
		}
	}
}

func (p *Pipe) UpdateLocal(l *lksdk.LocalParticipant) {
	p.localMu.Lock()
	p.local = l
	p.localMu.Unlock()
	if l != nil {
		p.readyOnce.Do(func() { close(p.ready) })
	}
}

func (p *Pipe) DetachLocal() {
	if p == nil {
		return
	}
	p.localMu.Lock()
	p.local = nil
	p.localMu.Unlock()
	p.warmOK.Store(false)
	p.warmGen.Add(1)
}

func (p *Pipe) AttachLocal(l *lksdk.LocalParticipant) {
	p.localMu.Lock()
	p.local = l
	p.localMu.Unlock()
	if l == nil {
		return
	}
	p.prewarm()
	p.readyOnce.Do(func() { close(p.ready) })
}

func (p *Pipe) prewarm() {
	if p == nil {
		return
	}
	p.localMu.RLock()
	local := p.local
	p.localMu.RUnlock()
	if local == nil {

		return
	}
	p.warmOK.Store(false)
	gen := p.warmGen.Add(1)

	ctx, cancel := context.WithTimeout(context.Background(), warmEnqueueTimeout)
	err := p.enqueue(ctx, outboundItem{warm: true, gen: gen})
	cancel()
	if err != nil {

		return
	}
	p.signalOutbound()
}

func (p *Pipe) Warm() bool { return p != nil && p.warmOK.Load() }

func (p *Pipe) SetWarmHandler(fn func(error)) {
	p.deadMu.Lock()
	p.onWarm = fn
	p.deadMu.Unlock()
}

func (p *Pipe) reportWarm(err error) {
	p.deadMu.Lock()
	fn := p.onWarm
	p.deadMu.Unlock()
	if fn != nil {
		fn(err)
	}
}

func (p *Pipe) SetRemoteID(id string) { p.remoteID.Store(&id) }

func (p *Pipe) GetRemoteID() string {
	v := p.remoteID.Load()
	if v == nil {
		return ""
	}
	return *v
}

func (p *Pipe) Start(ctx context.Context) error {
	p.ctxMu.Lock()
	if p.started.Swap(true) {
		p.ctxMu.Unlock()
		return nil
	}

	if p.closedFlag.Load() {
		p.recvCh = make(chan []byte, recvQueueSize)
		p.resetCh = make(chan error, 1)
		p.closed = make(chan struct{})
		p.outbound = make(chan outboundItem, outboundQueueSize)
		p.outboundWake = make(chan struct{}, 1)
		p.outboundBytes.Store(0)
		p.closedFlag.Store(false)
		p.deadFired.Store(false)
	}
	p.ctx, p.cancel = context.WithCancel(ctx)
	runCtx := p.ctx
	p.wg.Add(2)
	p.ctxMu.Unlock()
	p.ResetLiveness()
	go func() {
		defer p.wg.Done()
		p.publishWorker(runCtx)
	}()
	go func() {
		defer p.wg.Done()
		p.heartbeatLoop(runCtx)
	}()
	return nil
}

func (p *Pipe) heartbeatIntervalNow() time.Duration {
	interval := p.heartbeatInterval
	if interval <= 0 {
		interval = pipeHeartbeatInterval
	}
	switch idle.CurrentState() {
	case idle.Idle:
		if idleHeartbeatInterval > interval {
			return idleHeartbeatInterval
		}
	case idle.DeepIdle:
		if deepIdleHeartbeatInterval > interval {
			return deepIdleHeartbeatInterval
		}
	}
	return interval
}

func (p *Pipe) heartbeatLoop(ctx context.Context) {
	stealth.RunJitterLoopDynamic(ctx, func() stealth.JitterSpec {
		interval := p.heartbeatIntervalNow()
		return stealth.JitterSpec{Base: interval, Spread: 0.2, Min: interval}
	}, func(ctx context.Context) bool {
		if p.isClosed() {
			return false
		}

		if p.heartbeatReady() && p.heartbeatDue(time.Now()) {
			p.sendHeartbeat()
		}

		timeout := p.heartbeatTimeout
		if timeout <= 0 {
			timeout = pipeHeartbeatTimeout
		}
		if interval := p.heartbeatIntervalNow(); interval*3 > timeout {

			timeout = interval * 3
		}

		if !p.peerPresent.Load() {

			return true
		}
		if time.Since(time.Unix(0, p.lastRecv.Load())) >= timeout {
			p.fireDead()

			return true
		}
		return true
	})
}

func (p *Pipe) sendHeartbeat() {
	select {
	case <-p.closed:
		return
	default:
	}
	select {
	case p.outbound <- outboundItem{heartbeat: true}:
		p.signalOutbound()
	default:
	}
}

func (p *Pipe) heartbeatReady() bool {
	return p.peerPresent.Load() && p.dataSent.Load() > 0 && p.dataRecv.Load() > 0
}

func (p *Pipe) heartbeatDue(now time.Time) bool {
	interval := p.heartbeatIntervalNow()
	if interval <= 0 {
		interval = pipeHeartbeatInterval
	}
	last := p.lastSentNs.Load()
	if last <= 0 {
		return true
	}
	return now.Sub(time.Unix(0, last)) >= interval
}

func (p *Pipe) fireDead() {
	if p.deadFired.Swap(true) {
		return
	}
	p.deadMu.Lock()
	fn := p.onDead
	p.deadMu.Unlock()
	if fn != nil {
		fn()
	}
}

func (p *Pipe) PushIncoming(data []byte, senderIdentity string) {
	select {
	case <-p.closed:
		return
	default:
	}

	if isHeartbeatPayload(data) {

		if p.dataRecv.Load() > 0 {
			p.peerHeartbeat.Store(true)
		}
		return
	}

	rid := p.GetRemoteID()
	if rid != "" && senderIdentity != "" && senderIdentity != rid {
		if p.peerPresent.Load() || !p.adoptFirst.Load() {

			return
		}

		rid = senderIdentity
		p.SetRemoteID(senderIdentity)
	}

	if rid == "" && senderIdentity != "" {
		p.SetRemoteID(senderIdentity)
	}

	if senderIdentity != "" {
		p.adoptFirst.Store(false)
	}

	p.peerPresent.Store(true)
	p.noteIncoming()
	p.dataRecv.Add(1)

	select {
	case p.recvCh <- data:
		n := int64(len(data))
		p.ctr.UsefulRecv.Add(n)
		p.ctr.NetworkRecv.Add(n)
		p.ctr.MessagesRecv.Add(1)
		p.ctr.FramesRecv.Add(1)
	default:
		p.pushWithBackpressure(data)
	}
}

func (p *Pipe) pushWithBackpressure(data []byte) {
	deadline := time.Now().Add(recvOverflowWait)
	for {
		select {
		case p.recvCh <- data:
			n := int64(len(data))
			p.ctr.UsefulRecv.Add(n)
			p.ctr.NetworkRecv.Add(n)
			p.ctr.MessagesRecv.Add(1)
			p.ctr.FramesRecv.Add(1)
			return
		case <-p.closed:
			return
		default:
		}
		if time.Now().After(deadline) {
			p.dropped.Add(1)
			p.SignalReset(fmt.Errorf("%w: livekit: receive queue overflow", transport.ErrTransportReset))
			return
		}
		select {
		case <-p.closed:
			return
		case <-time.After(recvOverflowTick):
		}
	}
}

func (p *Pipe) Dropped() int64 { return p.dropped.Load() }

func (p *Pipe) SetRoomConnectedFunc(fn func() bool) {
	p.deadMu.Lock()
	p.roomConnected = fn
	p.deadMu.Unlock()
}

func (p *Pipe) roomIsConnected() bool {
	p.deadMu.Lock()
	fn := p.roomConnected
	p.deadMu.Unlock()
	if fn == nil {
		return true
	}
	return fn()
}

func retryablePublishError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	if strings.Contains(msg, "publish timed out") {
		return false
	}
	return strings.Contains(msg, "ensure publisher connected") ||
		strings.Contains(msg, "datachannel not found") ||
		strings.Contains(msg, "could not connect after")
}

func (p *Pipe) SendMessage(ctx context.Context, data []byte, _ string) error {
	if len(data) > maxPacketSize {
		return errors.New("livekit: message exceeds max packet size")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.closed:
		return io.EOF
	default:
	}

	select {
	case <-p.ready:
	case <-ctx.Done():
		return ctx.Err()
	case <-p.closed:
		return io.EOF
	}

	cp := make([]byte, len(data))
	copy(cp, data)
	if err := p.enqueue(ctx, outboundItem{data: cp}); err != nil {
		return err
	}
	p.signalOutbound()
	return nil
}

func (p *Pipe) enqueue(ctx context.Context, item outboundItem) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for {

		if p.outboundBytes.Load()+int64(len(item.data)) <= maxOutboundBytes {
			p.sendMu.RLock()
			if p.closedFlag.Load() {
				p.sendMu.RUnlock()
				return io.EOF
			}
			select {
			case p.outbound <- item:
				p.sendMu.RUnlock()
				p.outboundBytes.Add(int64(len(item.data)))
				return nil
			default:
				p.sendMu.RUnlock()
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-p.closed:
			return io.EOF
		case <-p.outboundWake:
		}
	}
}

func (p *Pipe) signalOutbound() {
	select {
	case p.outboundWake <- struct{}{}:
	default:
	}
}

func (p *Pipe) publishWorker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-p.closed:
			return
		case item := <-p.outbound:

			p.outboundBytes.Add(-int64(len(item.data)))
			p.publishItem(ctx, item)
			p.signalOutbound()
		}
	}
}

func (p *Pipe) publishItem(ctx context.Context, item outboundItem) {
	if p.isClosed() || p.ctxErr() != nil {

		if !item.heartbeat && !item.warm {
			p.dropped.Add(1)
		}
		return
	}

	if item.warm {
		err := p.warmPublisher(ctx)
		if err != nil {
			p.reportWarm(err)
			return
		}
		if p.warmGen.Load() == item.gen {
			p.warmOK.Store(true)
		}
		p.reportWarm(nil)
		return
	}

	if item.heartbeat {
		if !p.heartbeatReady() {
			return
		}
		p.publishStream(ctx, item)
		return
	}

	p.localMu.RLock()
	initialLocal := p.local
	p.localMu.RUnlock()
	if initialLocal == nil {
		p.dropped.Add(1)
		return
	}
	payload := item.data

	remotePresent := p.peerPresent.Load()
	budget := publishRetryWindow
	if !remotePresent || p.GetRemoteID() == "" {
		budget = noPeerPublishBudget
	}

	deadline := time.Now().Add(budget)
	delay := publishRetryBackoff
	for {
		p.localMu.RLock()
		local := p.local
		p.localMu.RUnlock()
		if local == nil {
			p.dropped.Add(1)
			return
		}
		opts := []lksdk.DataPublishOption{
			lksdk.WithDataPublishReliable(true),
			lksdk.WithDataPublishTopic(p.topic),
		}
		if rid := p.GetRemoteID(); rid != "" && p.peerPresent.Load() {
			opts = append(opts, lksdk.WithDataPublishDestination([]string{rid}))
		}
		err := p.publishOnce(ctx, local, payload, opts)
		if err == nil {

			p.notePublished(len(payload))
			return
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, io.EOF) {
			return
		}
		if p.isClosed() || p.ctxErr() != nil {
			p.dropped.Add(1)
			return
		}
		if !retryablePublishError(err) || !p.roomIsConnected() || time.Now().After(deadline) {
			p.reportPublishError(err)

			p.SignalReset(fmt.Errorf("%w: livekit: publish failed: %v", transport.ErrTransportReset, err))
			return
		}
		select {
		case <-time.After(publishRetryDelay(delay)):
		case <-ctx.Done():
			return
		case <-p.closed:
			return
		}
		delay = nextPublishRetryDelay(delay)
	}
}

func nextPublishRetryDelay(current time.Duration) time.Duration {
	if current <= 0 {
		current = publishRetryBackoff
	}
	next := current * 2
	if next < current || (publishRetryMaxBackoff > 0 && next > publishRetryMaxBackoff) {
		next = publishRetryMaxBackoff
	}
	return next
}

func publishRetryDelay(delay time.Duration) time.Duration {
	if delay <= 0 {
		return 0
	}
	if publishRetryJitterFrac > 0 {
		delay += time.Duration(float64(delay) * publishRetryJitterFrac * mrand.Float64())
	}
	return delay
}

func (p *Pipe) ctxErr() error {
	p.ctxMu.Lock()
	ctx := p.ctx
	p.ctxMu.Unlock()
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}

func (p *Pipe) publishStream(ctx context.Context, item outboundItem) {
	p.localMu.RLock()
	local := p.local
	p.localMu.RUnlock()
	if local == nil {
		return
	}

	opts := []lksdk.DataPublishOption{
		lksdk.WithDataPublishReliable(true),
		lksdk.WithDataPublishTopic(p.topic),
	}
	payload := p.nextHeartbeatPayload()

	_ = p.publishOnceTimeout(ctx, local, payload, opts, heartbeatPublishTimeout)
}

func (p *Pipe) nextHeartbeatPayload() []byte {
	payload := make([]byte, 12+mrand.IntN(21))
	copy(payload, "LKHB")
	_, _ = rand.Read(payload[4:])
	return payload
}

func (p *Pipe) warmPublisher(ctx context.Context) error {
	p.localMu.RLock()
	initialLocal := p.local
	p.localMu.RUnlock()
	if initialLocal == nil {
		return errors.New("livekit: warm-up without a local participant")
	}

	opts := []lksdk.DataPublishOption{
		lksdk.WithDataPublishReliable(true),
		lksdk.WithDataPublishTopic(p.topic),
	}

	deadline := time.Now().Add(warmRetryWindow)
	delay := publishRetryBackoff
	for {
		p.localMu.RLock()
		local := p.local
		p.localMu.RUnlock()
		if local == nil {
			return errors.New("livekit: warm-up without a local participant")
		}
		err := p.publishOnce(ctx, local, p.nextHeartbeatPayload(), opts)
		if err == nil {
			return nil
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, io.EOF) {
			return err
		}
		if !retryablePublishError(err) || !p.roomIsConnected() || time.Now().After(deadline) {
			return err
		}
		select {
		case <-time.After(publishRetryDelay(delay)):
		case <-ctx.Done():
			return ctx.Err()
		case <-p.closed:
			return io.EOF
		}
		delay = nextPublishRetryDelay(delay)
	}
}

func (p *Pipe) publishOnce(ctx context.Context, local *lksdk.LocalParticipant, data []byte, opts []lksdk.DataPublishOption) error {
	return p.publishOnceTimeout(ctx, local, data, opts, publishTimeout)
}

func (p *Pipe) publishOnceTimeout(ctx context.Context, local *lksdk.LocalParticipant, data []byte, opts []lksdk.DataPublishOption, timeout time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout <= 0 {
		timeout = publishTimeout
	}
	errCh := make(chan error, 1)
	fn := currentPublishFunc()
	go func() {
		errCh <- fn(local, data, opts...)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-errCh:
		return err
	case <-timer.C:
		return fmt.Errorf("livekit: publish timed out after %s", timeout)
	case <-ctx.Done():
		return ctx.Err()
	case <-p.closed:
		return io.EOF
	}
}

func (p *Pipe) notePublished(n int) {
	p.lastSentNs.Store(time.Now().UnixNano())
	p.dataSent.Add(1)
	size := int64(n)
	p.bytesSent.Add(size)
	p.ctr.UsefulSent.Add(size)
	p.ctr.NetworkSent.Add(size)
	p.ctr.MessagesSent.Add(1)
	p.ctr.FramesSent.Add(1)
}

func (p *Pipe) ReceiveMessage(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.closed:
		return nil, io.EOF
	case err := <-p.resetCh:
		return nil, err
	case data := <-p.recvCh:
		p.bytesRecv.Add(int64(len(data)))
		return data, nil
	}
}

func (p *Pipe) DeleteMessage(context.Context, string) error { return nil }
func (p *Pipe) SessionID() string                           { return p.topic }
func (p *Pipe) MaxMessageSize() int                         { return maxPacketSize }
func (p *Pipe) BytesSent() int64                            { return p.bytesSent.Load() }
func (p *Pipe) BytesRecv() int64                            { return p.bytesRecv.Load() }

func (p *Pipe) WalkLayers() []transport.Layer {
	return []transport.Layer{{Kind: "pipe", Type: "livekit", Engine: "rtc", Snapshot: p.ctr.Snapshot()}}
}

func (p *Pipe) Stop(_ context.Context) error {
	p.ctxMu.Lock()
	wasStarted := p.started.Swap(false)
	cancel := p.cancel
	p.cancel = nil
	p.ctxMu.Unlock()
	if wasStarted && cancel != nil {
		cancel()
	}

	p.signalOutbound()

	p.sendMu.Lock()
	closedNow := p.closedFlag.CompareAndSwap(false, true)
	if closedNow {
		close(p.closed)
	}
	p.sendMu.Unlock()
	if wasStarted {
		p.wg.Wait()
	}

	p.drainOutbound(false)
	return nil
}

var _ transport.Pipe = (*Pipe)(nil)
var _ transport.Telemetry = (*Pipe)(nil)
