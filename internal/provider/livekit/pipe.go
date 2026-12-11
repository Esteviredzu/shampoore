package livekit

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	mrand "math/rand/v2"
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

	publishTimeout = 5 * time.Second

	resetDedupWindow = 250 * time.Millisecond
)

var (
	recvOverflowWait = 5 * time.Second
	recvOverflowTick = 10 * time.Millisecond
)

var (
	heartbeatPayload = []byte("LKHB\x00\x01\x02\x03")

	pipeHeartbeatInterval = 5 * time.Second
	pipeHeartbeatTimeout  = 20 * time.Second

	idleHeartbeatInterval     = 30 * time.Second
	deepIdleHeartbeatInterval = 60 * time.Second
)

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

	peerPresent atomic.Bool

	adoptFirst atomic.Bool
	deadFired  atomic.Bool

	heartbeatInterval time.Duration
	heartbeatTimeout  time.Duration

	deadMu sync.Mutex
	onDead func()

	onPublishError func(error)

	resetMu   sync.Mutex
	lastReset time.Time

	ready     chan struct{}
	readyOnce sync.Once

	ctxMu     sync.Mutex
	ctx       context.Context
	cancel    context.CancelFunc
	started   atomic.Bool
	closeOnce sync.Once
	closed    chan struct{}
	wg        sync.WaitGroup

	bytesSent atomic.Int64
	bytesRecv atomic.Int64
	dropped   atomic.Int64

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

func (p *Pipe) PeerJoined(id string) bool {
	previous := p.GetRemoteID()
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
	if !p.started.CompareAndSwap(false, true) {
		p.ctxMu.Unlock()
		return nil
	}
	p.ctx, p.cancel = context.WithCancel(ctx)
	runCtx := p.ctx
	p.wg.Add(1)
	p.ctxMu.Unlock()
	p.ResetLiveness()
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
		select {
		case <-p.closed:
			return false
		default:
		}
		p.sendHeartbeat()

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
			return false
		}
		return true
	})
}

func (p *Pipe) sendHeartbeat() {
	rid := p.GetRemoteID()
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
	if rid != "" {
		opts = append(opts, lksdk.WithDataPublishDestination([]string{rid}))
	}

	payload := make([]byte, 12+mrand.IntN(21))
	copy(payload, "LKHB")
	_, _ = rand.Read(payload[4:])
	_ = local.PublishDataPacket(lksdk.UserData(payload), opts...)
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
	select {
	case <-p.closed:
		return
	default:
	}

	p.peerPresent.Store(true)
	p.noteIncoming()
	if isHeartbeatPayload(data) {
		p.peerHeartbeat.Store(true)
		return
	}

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

func (p *Pipe) SendMessage(ctx context.Context, data []byte, _ string) error {
	if len(data) > maxPacketSize {
		return errors.New("livekit: message exceeds max packet size")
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

	p.localMu.RLock()
	local := p.local
	p.localMu.RUnlock()
	if local == nil {
		return errors.New("livekit: not connected")
	}

	opts := []lksdk.DataPublishOption{
		lksdk.WithDataPublishReliable(true),
		lksdk.WithDataPublishTopic(p.topic),
	}
	if rid := p.GetRemoteID(); rid != "" {
		opts = append(opts, lksdk.WithDataPublishDestination([]string{rid}))
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- local.PublishDataPacket(lksdk.UserData(data), opts...)
	}()
	timer := time.NewTimer(publishTimeout)
	defer timer.Stop()
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case err := <-errCh:
		if err != nil {
			p.reportPublishError(err)
			return err
		}
	case <-timer.C:
		err := fmt.Errorf("livekit: publish timed out after %s", publishTimeout)
		p.reportPublishError(err)
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-p.closed:
		return io.EOF
	}
	p.lastSentNs.Store(time.Now().UnixNano())
	n := int64(len(data))
	p.bytesSent.Add(n)
	p.ctr.UsefulSent.Add(n)
	p.ctr.NetworkSent.Add(n)
	p.ctr.MessagesSent.Add(1)
	p.ctr.FramesSent.Add(1)
	return nil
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
	p.closeOnce.Do(func() {
		p.ctxMu.Lock()
		cancel := p.cancel
		p.ctxMu.Unlock()
		if cancel != nil {
			cancel()
		}
		close(p.closed)
	})
	p.wg.Wait()
	return nil
}

var _ transport.Pipe = (*Pipe)(nil)
var _ transport.Telemetry = (*Pipe)(nil)
