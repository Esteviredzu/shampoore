package bond

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	mrand "math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/retry"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type tubeLike interface {
	Send(ctx context.Context, data []byte) error
	Receive(ctx context.Context) ([]byte, error)
	MaxMessageSize() int
}

type restartableTube interface {
	RestartTransport(ctx context.Context) error
	TransportGeneration() uint32
}

type selfHealingTube interface {
	SelfHealing() bool
}

const (
	writeTimeout    = 5 * time.Second
	samplePeriod    = 2 * time.Second
	enqueueDeadline = 30 * time.Second
	enqueueWaitTick = 20 * time.Millisecond

	warmupWriteTimeout = 1500 * time.Millisecond

	maxReorderChunks = 4096

	defaultGapTimeout = 25 * time.Second
	minGapTick        = 10 * time.Millisecond

	defaultNackInterval = 200 * time.Millisecond

	maxSentChunks = 8192
	maxSentBytes  = 20 * 1024 * 1024

	minDynamicWindowBytes  = 512 * 1024
	maxDynamicWindowBytes  = 20 * 1024 * 1024
	minDynamicWindowChunks = 2048
	maxDynamicWindowChunks = 8192

	maxWindowChunks = 8192

	ackStrideChunks = 32
	ackDelayMax     = 10 * time.Millisecond

	tlpCheckInterval    = 50 * time.Millisecond
	tlpOverheadMaxRatio = 0.05

	hedgeAfterFactor = 1.5
	hedgeLossCeiling = 0.20

	hedgeProgressWindow = 250 * time.Millisecond

	idleLoopSleep = 250 * time.Millisecond

	maxRetiredSessions = 8

	maxReadyChunks = 4096

	maxReadyQueueBytes = 12 * 1024 * 1024

	maxConsecutiveResets = 8

	keepaliveSendTimeout = 5 * time.Second
	warmupPingInterval   = 1500 * time.Millisecond
	warmupPingDuration   = 5 * time.Second

	warmupChunks = 8

	reviveBaseBackoff  = int64(300 * time.Millisecond)
	reviveMaxBackoff   = int64(5 * time.Second)
	retransmitWaitTick = 20 * time.Millisecond

	tubeRestartBaseBackoff = 300 * time.Millisecond
	tubeRestartMaxBackoff  = 30 * time.Second

	degradedProbeInterval = 5 * time.Second

	warmupRetryBackoff    = 50 * time.Millisecond
	maxWarmupRetryBackoff = 500 * time.Millisecond

	noTubeEnqueueGrace = 1500 * time.Millisecond

	smallDatagramBytes = 1400

	deadTubeProbeInterval = time.Second

	deadLivenessProbe = 30 * time.Second

	parkedProbeBackoff   = 10 * time.Second
	stragglerQuarantine  = 15 * time.Second
	maxRetransmitWorkers = 4
	minRetransmitGap     = 20 * time.Millisecond

	maxTLPCandidates = 64
	maxTLPHedges     = 8

	reorderSoftLimitRatio = 2

	idleKeepaliveInterval     = 30 * time.Second
	deepIdleKeepaliveInterval = 60 * time.Second
	idleTLPInterval           = 250 * time.Millisecond
	deepIdleTLPInterval       = time.Second
	idleAckDelay              = 100 * time.Millisecond
	idleLivenessTick          = 5 * time.Second
	deepIdleLivenessTick      = 10 * time.Second
)

func probeTimeout() time.Duration {
	return probeTimeoutFor(keepaliveInterval)
}

func probeTimeoutFor(keepalive time.Duration) time.Duration {
	if probeTimeoutOverride > 0 {
		return probeTimeoutOverride
	}
	d := 3 * keepalive
	if d < 25*time.Second {
		d = 25 * time.Second
	}
	return d
}

var probeTimeoutOverride time.Duration

var livenessCheckInterval = time.Second

var noTubeGraceTimeout = 10 * time.Second

var networkChangeSendBudget = 45 * time.Second

type sentEntry struct {
	data           []byte
	size           int
	sf             *subflow
	sentAt         time.Time
	delivered0     int64
	deliveredTime0 time.Time
	sacked         bool
	retransmitted  bool

	lastResend     time.Time
	inflightActive bool
}

var keepaliveInterval = 10 * time.Second

var superviseInterval = time.Second

var errSubflowReceiveStopped = errors.New("subflow receive stopped")

func retryableTubeError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, transport.ErrTransportReset) ||
		errors.Is(err, transport.ErrPipeReset) ||
		errors.Is(err, io.EOF) {
		return true
	}
	return false
}

var errPeerSessionReset = fmt.Errorf("%w: bond: peer session reset", transport.ErrTransportReset)

type chunkKind uint8

const (
	chunkPrimary chunkKind = iota

	chunkDuplicate

	chunkRetransmit
)

type queuedChunk struct {
	seq  uint32
	data []byte
	kind chunkKind

	epoch uint32
}

type connOptions struct {
	maxReorder    int
	gapTimeout    time.Duration
	nackInterval  time.Duration
	maxSentChunks int
	maxSentBytes  int

	enqueueTimeout time.Duration
	noTubeGrace    time.Duration
	sendBudget     time.Duration
	probeHold      time.Duration

	retiredLocal []uint32

	retryGate *retry.Gate
}

func defaultConnOptions() connOptions {
	return connOptions{
		maxReorder:     maxReorderChunks,
		gapTimeout:     defaultGapTimeout,
		nackInterval:   defaultNackInterval,
		maxSentChunks:  maxSentChunks,
		maxSentBytes:   maxSentBytes,
		enqueueTimeout: enqueueDeadline,
		noTubeGrace:    noTubeGraceTimeout,
		sendBudget:     noTubeGraceTimeout,
		probeHold:      2 * keepaliveInterval,
	}
}

func aggregateMaxPayload(tubes []tubeLike) int {
	maxPayload := 65535
	for _, t := range tubes {
		if m := t.MaxMessageSize(); m > 200 && m-100 < maxPayload {
			maxPayload = m - 100
		}
	}
	if maxPayload < 1024 {
		maxPayload = 1024
	}
	if maxPayload > 60000 {
		maxPayload = 60000
	}
	return maxPayload
}

func newSessionID() uint32 {
	var buf [4]byte
	for attempt := 0; attempt < 8; attempt++ {
		if _, err := rand.Read(buf[:]); err != nil {
			break
		}
		if id := binary.BigEndian.Uint32(buf[:]); id != 0 {
			return id
		}
	}
	return uint32(time.Now().UnixNano()) | 1
}

type BondConn struct {
	ctx    context.Context
	cancel context.CancelFunc

	sched      *scheduler
	maxPayload atomic.Int64
	logger     logging.ContextLogger

	maxReorder    int
	gapTimeout    time.Duration
	nackInterval  time.Duration
	maxSentChunks int
	maxSentBytes  int

	enqueueTimeout time.Duration
	noTubeGrace    time.Duration
	sendBudget     time.Duration
	probeHold      time.Duration

	networkGraceUntil atomic.Int64

	retryGate *retry.Gate

	session   uint32
	createdAt time.Time

	readySignal chan struct{}

	readySpace  chan struct{}
	nackSignal  chan struct{}
	ackSignal   chan struct{}
	schedSignal chan struct{}
	tlpSignal   chan struct{}

	windowSignal chan struct{}

	resetSignal chan struct{}
	softReset   atomic.Bool

	readyMu    sync.Mutex
	readyQueue [][]byte
	readyBytes int

	mu               sync.Mutex
	reorder          map[uint32][]byte
	gapSince         time.Time
	readCh           chan []byte
	readBuf          []byte
	readMu           sync.Mutex
	unackedRecvCount int
	highestRecvSeq   uint32

	recvSeq      uint32
	recvAckState atomic.Uint64

	remoteSession    uint32
	remoteSessionSet bool
	retiredSessions  map[uint32]struct{}
	retiredOrder     []uint32

	retiredLocal map[uint32]struct{}

	sentMu           sync.Mutex
	unacked          map[uint32]*sentEntry
	sentBytes        int
	sentAck          uint32
	highestSackedSeq uint32

	totalPrimaryBytes atomic.Int64

	ackedBytes           atomic.Int64
	totalRetransmitBytes atomic.Int64
	totalHedgeBytes      atomic.Int64
	hedgeCount           atomic.Int64
	retransmitCount      atomic.Int64

	sendSeq uint32

	sendEpoch atomic.Uint32

	readers atomic.Int32

	failOnce sync.Once
	failErr  error
	failed   chan struct{}
	readErr  chan error

	closeOnce sync.Once
	closed    chan struct{}
	wg        sync.WaitGroup

	wgMu        sync.Mutex
	stopping    atomic.Bool
	warmupLimit uint32
	nackWorkers chan struct{}

	idleController *idle.Controller
}

func (bc *BondConn) spawn(fn func()) bool {
	bc.wgMu.Lock()
	defer bc.wgMu.Unlock()
	if bc.stopping.Load() {
		return false
	}
	bc.wg.Add(1)
	go fn()
	return true
}

func (bc *BondConn) spawnTracked(fn func()) bool {
	return bc.spawn(func() {
		defer bc.wg.Done()
		fn()
	})
}

func (bc *BondConn) markDead(sf *subflow, err error) {
	if sf == nil {
		return
	}
	bc.sched.MarkDead(sf, err)
	bc.releaseSentOn(sf)
	bc.signalSched()
	bc.signalSendWindow()
}

func (bc *BondConn) releaseSentOn(sf *subflow) int {
	if bc == nil || sf == nil {
		return 0
	}
	bc.sentMu.Lock()
	defer bc.sentMu.Unlock()
	released := 0
	for _, entry := range bc.unacked {
		if entry == nil || entry.sacked || entry.sf != sf {
			continue
		}
		if entry.inflightActive {
			sf.inflightBytes.Add(-int64(entry.size))
			entry.inflightActive = false
		}
		entry.sf = nil
		entry.sentAt = time.Time{}
		entry.delivered0 = 0
		entry.deliveredTime0 = time.Time{}
		released++
	}
	return released
}

func (bc *BondConn) markAlive(sf *subflow) {
	if sf == nil {
		return
	}
	bc.sched.MarkAlive(sf)
	bc.signalSched()
	bc.signalSendWindow()
}

func (bc *BondConn) markGone(sf *subflow) {
	if sf == nil {
		return
	}
	bc.sched.MarkGone(sf)
	bc.signalSched()
	bc.signalSendWindow()
}

func NewBondConn(
	ctx context.Context,
	names []string,
	tubes []tubeLike,
	logger logging.ContextLogger,
) *BondConn {
	return newBondConn(ctx, names, tubes, logger, defaultConnOptions())
}

func newBondConnWithRetired(
	ctx context.Context,
	names []string,
	tubes []tubeLike,
	logger logging.ContextLogger,
	retired []uint32,
	gate *retry.Gate,
) *BondConn {
	opts := defaultConnOptions()
	opts.retiredLocal = append([]uint32(nil), retired...)
	opts.retryGate = gate
	return newBondConn(ctx, names, tubes, logger, opts)
}

func bondRetryKey(name string) string {
	return "bond/" + name
}

func newBondConn(
	ctx context.Context,
	names []string,
	tubes []tubeLike,
	logger logging.ContextLogger,
	opts connOptions,
) *BondConn {
	if opts.maxReorder <= 0 {
		opts.maxReorder = maxReorderChunks
	}
	if opts.gapTimeout <= 0 {
		opts.gapTimeout = defaultGapTimeout
	}
	if opts.nackInterval <= 0 {
		opts.nackInterval = defaultNackInterval
	}
	if opts.maxSentChunks <= 0 {
		opts.maxSentChunks = maxSentChunks
	}
	if opts.maxSentBytes <= 0 {
		opts.maxSentBytes = maxSentBytes
	}
	if opts.enqueueTimeout <= 0 {
		opts.enqueueTimeout = enqueueDeadline
	}
	if opts.noTubeGrace <= 0 {
		opts.noTubeGrace = noTubeGraceTimeout
	}
	if opts.sendBudget <= 0 {
		opts.sendBudget = opts.noTubeGrace
	}
	if opts.probeHold <= 0 {
		opts.probeHold = 2 * keepaliveInterval
	}

	c, cancel := context.WithCancel(ctx)
	maxPayload := aggregateMaxPayload(tubes)
	retiredLocal := make(map[uint32]struct{}, len(opts.retiredLocal))
	for _, id := range opts.retiredLocal {
		if id != 0 {
			retiredLocal[id] = struct{}{}
		}
	}

	bc := &BondConn{
		ctx:             c,
		cancel:          cancel,
		sched:           newScheduler(names, tubes),
		logger:          logger,
		maxReorder:      opts.maxReorder,
		gapTimeout:      opts.gapTimeout,
		nackInterval:    opts.nackInterval,
		maxSentChunks:   opts.maxSentChunks,
		maxSentBytes:    opts.maxSentBytes,
		enqueueTimeout:  opts.enqueueTimeout,
		noTubeGrace:     opts.noTubeGrace,
		sendBudget:      opts.sendBudget,
		probeHold:       opts.probeHold,
		session:         newSessionID(),
		createdAt:       time.Now(),
		readySignal:     make(chan struct{}, 1),
		readySpace:      make(chan struct{}, 1),
		nackSignal:      make(chan struct{}, 1),
		ackSignal:       make(chan struct{}, 1),
		schedSignal:     make(chan struct{}, 1),
		tlpSignal:       make(chan struct{}, 1),
		windowSignal:    make(chan struct{}, 1),
		resetSignal:     make(chan struct{}, 1),
		reorder:         make(map[uint32][]byte),
		readCh:          make(chan []byte, 512),
		retiredSessions: make(map[uint32]struct{}),
		retiredLocal:    retiredLocal,
		retryGate:       opts.retryGate,
		unacked:         make(map[uint32]*sentEntry),
		failed:          make(chan struct{}),
		readErr:         make(chan error, 1),
		closed:          make(chan struct{}),
		warmupLimit:     uint32(5 + mrand.IntN(8)),
		nackWorkers:     make(chan struct{}, 2),
	}
	bc.maxPayload.Store(int64(maxPayload))

	bc.readers.Store(0)
	bc.sendEpoch.Store(1)
	for _, sf := range bc.sched.list() {
		bc.startSubflowLoops(sf)
	}
	bc.wg.Add(1)
	go bc.dispatchLoop()
	bc.wg.Add(1)
	go bc.statsLoop()
	bc.wg.Add(1)
	go bc.gapLoop()
	bc.wg.Add(1)
	go bc.nackLoop()
	bc.wg.Add(1)
	go bc.ackLoop()
	bc.wg.Add(1)
	go bc.tlpLoop()
	bc.wg.Add(1)
	go bc.livenessLoop()
	for _, sf := range bc.sched.list() {
		sf := sf
		bc.wg.Add(1)
		go bc.keepaliveSubflowLoop(sf)
	}

	for _, sf := range bc.sched.list() {
		sf := sf
		if !bc.spawnTracked(func() { bc.warmupProbe(sf) }) {
			break
		}
	}
	bc.wg.Add(1)
	go bc.superviseLoop()
	return bc
}

func (bc *BondConn) startSubflowLoops(sf *subflow) {
	if sf == nil {
		return
	}
	if sf.readerOn.CompareAndSwap(false, true) {
		bc.readers.Add(1)
		if !bc.spawn(func() { bc.readLoop(sf) }) {
			sf.readerOn.Store(false)
			bc.readers.Add(-1)
		}
	}
	if sf.workerOn.CompareAndSwap(false, true) {
		if !bc.spawn(func() { bc.workerLoop(sf) }) {
			sf.workerOn.Store(false)
		}
	}
}

func (bc *BondConn) elapsedMs() uint32 {
	ms := time.Since(bc.createdAt).Milliseconds()
	if ms < 0 {
		ms = 0
	}
	return uint32(ms)
}

func (bc *BondConn) idleState() idle.State {
	if bc.idleController != nil {
		return bc.idleController.State()
	}
	return idle.CurrentState()
}

func (bc *BondConn) effectiveSendBudget() time.Duration {
	budget := bc.sendBudget
	if until := bc.networkGraceUntil.Load(); until > 0 && time.Now().UnixNano() < until {
		if networkChangeSendBudget > budget {
			budget = networkChangeSendBudget
		}
	}
	return budget
}

func (bc *BondConn) coldPoolBudget() time.Duration {
	return bc.effectiveSendBudget()
}

func (bc *BondConn) noteNetworkChange() {
	bc.networkGraceUntil.Store(time.Now().Add(networkChangeSendBudget).UnixNano())
	bc.signalSched()
	bc.signalSendWindow()
}

func (bc *BondConn) SetIdleController(c *idle.Controller) {
	if bc == nil {
		return
	}
	bc.idleController = c
}

func (bc *BondConn) keepaliveEvery() time.Duration {
	switch bc.idleState() {
	case idle.Idle:
		if idleKeepaliveInterval > keepaliveInterval {
			return idleKeepaliveInterval
		}
	case idle.DeepIdle:
		if deepIdleKeepaliveInterval > keepaliveInterval {
			return deepIdleKeepaliveInterval
		}
	}
	return keepaliveInterval
}

func (bc *BondConn) tlpEvery(base time.Duration) time.Duration {
	switch bc.idleState() {
	case idle.Idle:
		if idleTLPInterval > base {
			return idleTLPInterval
		}
	case idle.DeepIdle:
		if deepIdleTLPInterval > base {
			return deepIdleTLPInterval
		}
	}
	return base
}

func (bc *BondConn) ackEvery(base time.Duration) time.Duration {
	switch bc.idleState() {
	case idle.Idle:
		return idleAckDelay
	case idle.DeepIdle:
		return idleLoopSleep
	}
	return base
}

func (bc *BondConn) livenessEvery() time.Duration {
	switch bc.idleState() {
	case idle.Idle:
		if idleLivenessTick > livenessCheckInterval {
			return idleLivenessTick
		}
	case idle.DeepIdle:
		if deepIdleLivenessTick > livenessCheckInterval {
			return deepIdleLivenessTick
		}
	}
	return livenessCheckInterval
}

func (bc *BondConn) idleWake() <-chan struct{} {
	if bc.idleController != nil {
		return bc.idleController.Changes()
	}
	return idle.Current().Changes()
}

func (bc *BondConn) keepaliveSubflowLoop(sf *subflow) {
	defer bc.wg.Done()
	first := true
	stealth.RunJitterLoopWakeDynamic(bc.ctx, func() stealth.JitterSpec {
		if time.Since(bc.createdAt) < warmupPingDuration {
			return stealth.JitterSpec{Base: warmupPingInterval, Spread: 0.2, Min: warmupPingInterval}
		}
		if bc.sched.isDead(sf) {
			return stealth.JitterSpec{Base: deadLivenessProbe, Spread: 0.2, Min: deadLivenessProbe}
		}
		interval := bc.keepaliveEvery()
		return stealth.JitterSpec{Base: interval, Spread: 0.25, Min: interval}
	}, sf.probeWake, func(context.Context) bool {
		if bc.isClosed() || bc.terminalErr() != nil {
			return false
		}
		if first {
			first = false
			if stealth.SleepCtx(bc.ctx, warmupPingInterval) != nil {
				return false
			}
		}
		bc.sendKeepalive(sf, true)
		return true
	})
}

func (bc *BondConn) livenessLoop() {
	defer bc.wg.Done()
	timer := time.NewTimer(bc.livenessEvery())
	defer timer.Stop()
	idleChanges := bc.idleWake()
	for {
		select {
		case <-bc.closed:
			return
		case <-bc.failed:
			return
		case <-bc.ctx.Done():
			return
		case <-idleChanges:
			idleChanges = bc.idleWake()
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(bc.livenessEvery())
			continue
		case <-timer.C:
			timer.Reset(bc.livenessEvery())
		}
		timeout := probeTimeoutFor(bc.keepaliveEvery())
		for _, sf := range bc.sched.list() {
			if sf.loadTube() == nil || bc.sched.isDead(sf) {
				continue
			}
			if !bc.sched.LivenessExpired(sf, timeout) {
				continue
			}
			if bc.logger != nil {
				bc.logger.Warn("bond: subflow ", sf.name,
					" accepted sends but stopped answering pings; parking it")
			}

			if !bc.sched.hasRecentInbound(sf, timeout) {
				bc.sched.MarkParked(sf, parkedProbeBackoff)
			}
			bc.signalSched()
			bc.signalSendWindow()
		}
	}
}

func (bc *BondConn) warmupProbe(sf *subflow) {
	if sf == nil || bc.ctx.Err() != nil || bc.isClosed() || bc.terminalErr() != nil {
		return
	}
	if bc.sched.isDead(sf) {
		return
	}
	tube := sf.loadTube()
	if tube == nil {
		return
	}
	sf.lastProbe.Store(time.Now().UnixNano())
	ack, ackSession := bc.outboundAck()
	frame := encodeControlFrame(controlPing, bc.session, ack, ackSession, encodePingArgs(sf.probeSeq.Add(1), bc.elapsedMs()))
	ctx, cancel := context.WithTimeout(bc.ctx, keepaliveSendTimeout)

	_ = tube.Send(ctx, frame)
	cancel()
}

func (bc *BondConn) sendKeepalive(sf *subflow, markDead bool) {
	if bc.ctx == nil || bc.ctx.Err() != nil || bc.isClosed() || bc.terminalErr() != nil || sf == nil {
		return
	}
	dead := bc.sched.isDead(sf)
	if sf.degraded() {

		now := time.Now().UnixNano()
		if last := sf.lastProbe.Load(); last != 0 && now-last < int64(degradedProbeInterval) {
			return
		}
	} else if dead {
		now := time.Now().UnixNano()
		if last := sf.lastProbe.Load(); last != 0 && now-last < int64(deadTubeProbeInterval) {
			return
		}
	}
	sf.lastProbe.Store(time.Now().UnixNano())
	tube := sf.loadTube()
	if tube == nil {
		return
	}
	ack, ackSession := bc.outboundAck()
	frame := encodeControlFrame(controlPing, bc.session, ack, ackSession, encodePingArgs(sf.probeSeq.Add(1), bc.elapsedMs()))
	ctx, cancel := context.WithTimeout(bc.ctx, keepaliveSendTimeout)
	err := tube.Send(ctx, frame)
	cancel()
	if err != nil {
		if markDead {
			bc.markDead(sf, err)
		}
		if bc.logger != nil {
			bc.logger.Debug("bond: keepalive on ", sf.name, " failed: ", err)
		}
		return
	}
	bc.sched.NoteProbeSent(sf, time.Now())

	if !dead {
		bc.sched.markProbeAlive(sf, bc.probeHold)
	}
}

func (bc *BondConn) fail(reason error) {
	if reason == nil {
		return
	}
	bc.failOnce.Do(func() {
		if bc.logger != nil {
			bc.logger.Warn("bond: session reset: ", reason)
		}
		bc.failErr = fmt.Errorf("%w: %v", transport.ErrTransportReset, reason)
		select {
		case bc.readErr <- bc.failErr:
		default:
		}
		close(bc.failed)
		bc.cancel()
	})
}

func (bc *BondConn) terminalErr() error {
	select {
	case <-bc.failed:
		return bc.failErr
	default:
		return nil
	}
}

func (bc *BondConn) isClosed() bool {
	select {
	case <-bc.closed:
		return true
	default:
		return false
	}
}

func (bc *BondConn) MaxPayload() int {
	limit := bc.maxPayload.Load()
	if limit <= 0 {
		return 1024
	}
	return int(limit)
}

func (bc *BondConn) refreshMaxPayload() {
	subs := bc.sched.list()
	tubes := make([]tubeLike, 0, len(subs))
	for _, sf := range subs {
		if tube := sf.loadTube(); tube != nil {
			tubes = append(tubes, tube)
		}
	}
	if len(tubes) == 0 {
		return
	}
	bc.maxPayload.Store(int64(aggregateMaxPayload(tubes)))
}

func (bc *BondConn) addSubflow(name string, tube tubeLike, everReady bool) bool {
	if tube == nil || bc.ctx.Err() != nil || bc.isClosed() || bc.terminalErr() != nil {
		return false
	}
	sf := bc.sched.addSubflow(name, tube)

	if everReady {

		sf.everReady.Store(true)
		bc.markAlive(sf)
	}
	bc.refreshMaxPayload()
	bc.startSubflowLoops(sf)
	if !bc.spawnTracked(func() { bc.sendKeepalive(sf, false) }) {
		return false
	}
	bc.signalSched()
	bc.signalSendWindow()
	return true
}

func (bc *BondConn) noteReadySubflow(name string) {
	if bc == nil {
		return
	}
	for _, sf := range bc.sched.list() {
		if sf.name != name {
			continue
		}
		sf.everReady.Store(true)
		return
	}
}

func (bc *BondConn) dropSubflow(name string) {
	for _, sf := range bc.sched.list() {
		if sf.name == name {
			bc.markGone(sf)
			sf.cancelRead()
			break
		}
	}
	bc.signalSched()
	bc.signalSendWindow()
}

func (bc *BondConn) swapTube(name string, tube tubeLike) bool {
	if tube == nil || bc.ctx.Err() != nil || bc.isClosed() || bc.terminalErr() != nil {
		return false
	}
	for _, sf := range bc.sched.list() {
		if sf.name != name {
			continue
		}
		sf.swapTube(tube)
		sf.lastProbe.Store(0)
		sf.lastDataFail.Store(0)
		bc.markAlive(sf)
		if !bc.spawnTracked(func() { bc.sendKeepalive(sf, false) }) {
			return false
		}
		if sf.readerOn.CompareAndSwap(false, true) {
			bc.readers.Add(1)
			if !bc.spawn(func() { bc.readLoop(sf) }) {
				sf.readerOn.Store(false)
				bc.readers.Add(-1)
			}
		}
		bc.refreshMaxPayload()
		bc.signalSched()
		bc.signalSendWindow()
		return true
	}

	return bc.addSubflow(name, tube, true)
}

func (bc *BondConn) superviseLoop() {
	defer bc.wg.Done()

	ticker := time.NewTicker(superviseInterval)
	defer ticker.Stop()

	for {
		select {
		case <-bc.closed:
			return
		case <-bc.failed:
			return
		case <-bc.ctx.Done():
			return
		case <-ticker.C:
		}
		if bc.ctx.Err() != nil || bc.isClosed() || bc.terminalErr() != nil {
			return
		}
		now := time.Now().UnixNano()
		for _, sf := range bc.sched.list() {

			if sf.restartPending.Load() {
				if sf.restarting.Load() {
					continue
				}
				if sf.loadTube() == nil {
					continue
				}
				if !sf.restartPending.CompareAndSwap(true, false) {
					continue
				}
				if !sf.restarting.CompareAndSwap(false, true) {
					sf.restartPending.Store(true)
					continue
				}
				bc.spawnTracked(func() { bc.restartTube(sf) })
				continue
			}
			if sf.readerOn.Load() {
				continue
			}
			if sf.loadTube() == nil {
				continue
			}
			if sf.reviveAt.Load() > now {
				continue
			}
			if !sf.readerOn.CompareAndSwap(false, true) {
				continue
			}
			bc.readers.Add(1)
			if !bc.spawn(func() { bc.readLoop(sf) }) {
				sf.readerOn.Store(false)
				bc.readers.Add(-1)
			}
		}
	}
}

func (bc *BondConn) requestTubeRestart(sf *subflow) {
	if sf == nil || bc.ctx.Err() != nil || bc.isClosed() || bc.terminalErr() != nil {
		return
	}
	tube := sf.loadTube()
	if tube == nil {
		return
	}
	if _, ok := tube.(restartableTube); !ok {
		return
	}

	if sh, ok := tube.(selfHealingTube); ok && sh.SelfHealing() {
		return
	}
	sf.restartPending.Store(true)
	bc.signalSched()
}

func (bc *BondConn) restartTube(sf *subflow) {
	defer sf.restarting.Store(false)
	if sf == nil || bc.ctx.Err() != nil || bc.isClosed() || bc.terminalErr() != nil {
		return
	}
	tube := sf.loadTube()
	restartable, ok := tube.(restartableTube)
	if !ok {
		return
	}

	backoff := time.Duration(sf.restartBackoff.Load())
	if backoff <= 0 {
		backoff = tubeRestartBaseBackoff
	}

	release, waited, waitErr := bc.retryGate.Acquire(bc.ctx, bondRetryKey(sf.name))
	if waitErr != nil {
		sf.restartPending.Store(true)
		sf.restartAt.Store(time.Now().Add(backoff).UnixNano())
		return
	}
	if bc.logger != nil && waited > time.Second {
		bc.logger.Debug("bond: restart of ", sf.name, " waited ", waited, " in the retry queue")
	}

	sf.cancelRead()

	if bc.logger != nil {
		bc.logger.Info("bond: restarting subflow ", sf.name, " transport after a retryable failure")
	}
	restartCtx, cancel := context.WithTimeout(bc.ctx, tubeRestartStopTimeout+tubeRestartMaxBackoff)
	err := restartable.RestartTransport(restartCtx)
	cancel()

	release(err)
	if bc.ctx.Err() != nil || bc.isClosed() || bc.terminalErr() != nil {
		return
	}
	if err != nil {

		backoff *= 2
		if backoff > tubeRestartMaxBackoff {
			backoff = tubeRestartMaxBackoff
		}
		sf.restartBackoff.Store(int64(backoff))
		sf.setLastError(fmt.Errorf("bond: restart %s: %w", sf.name, err))
		if bc.logger != nil {
			bc.logger.Warn("bond: restart of ", sf.name, " failed; retrying in ", backoff, ": ", err)
		}
		bc.markDead(sf, err)
		sf.restartPending.Store(true)
		sf.reviveAt.Store(time.Now().Add(backoff).UnixNano())
		sf.restartAt.Store(time.Now().Add(backoff).UnixNano())
		return
	}

	sf.restartBackoff.Store(0)
	sf.reviveBackoff.Store(0)
	sf.reviveAt.Store(0)
	sf.restartAt.Store(0)

	sf.confirmed.Store(false)
	sf.deadUntil.Store(0)
	sf.parked.Store(false)
	sf.quarantineUntil.Store(0)
	bc.refreshMaxPayload()
	bc.signalSched()
	bc.signalSendWindow()

	if sf.readerOn.CompareAndSwap(false, true) {
		bc.readers.Add(1)
		if !bc.spawn(func() { bc.readLoop(sf) }) {
			sf.readerOn.Store(false)
			bc.readers.Add(-1)
		}
	}

	if !bc.spawnTracked(func() { bc.sendKeepalive(sf, false) }) && bc.logger != nil {
		bc.logger.Debug("bond: could not send the warm-up ping for ", sf.name)
	}
	if bc.logger != nil {
		bc.logger.Info("bond: subflow ", sf.name, " transport restarted")
	}
}

func (bc *BondConn) noteReaderExit(sf *subflow, progressed bool) {
	sf.readerOn.Store(false)
	if bc.ctx.Err() != nil || bc.isClosed() || bc.terminalErr() != nil {
		return
	}
	backoff := sf.reviveBackoff.Load()
	if progressed || backoff <= 0 {
		backoff = reviveBaseBackoff
	} else {
		backoff *= 2
		if backoff > reviveMaxBackoff {
			backoff = reviveMaxBackoff
		}
	}
	sf.reviveBackoff.Store(backoff)
	sf.reviveAt.Store(time.Now().Add(time.Duration(backoff)).UnixNano())
}

func (bc *BondConn) signalSched() {
	select {
	case bc.schedSignal <- struct{}{}:
	default:
	}

	select {
	case bc.tlpSignal <- struct{}{}:
	default:
	}
}

func (bc *BondConn) workerLoop(sf *subflow) {
	defer bc.wg.Done()
	defer sf.workerOn.Store(false)
	defer close(sf.workerDone)

	for {
		select {
		case <-bc.closed:
			return
		case <-bc.failed:
			return
		case <-bc.ctx.Done():
			return
		case chunk := <-sf.queue:
			if chunk.kind == chunkPrimary {
				sf.queuedBytes.Add(-int64(len(chunk.data)))
			}
			bc.signalSched()
			sf.inflight.Add(1)
			bc.sendChunk(sf, chunk)
			sf.inflight.Add(-1)
			bc.signalSched()
			bc.signalSendWindow()
		}
	}
}

func (bc *BondConn) attachChunkInflight(seq uint32, path *subflow, size int, sentAt time.Time, del0 int64, delT0 time.Time) bool {
	bc.sentMu.Lock()
	defer bc.sentMu.Unlock()
	entry, ok := bc.unacked[seq]
	if !ok || entry.sacked {
		return false
	}
	if entry.inflightActive && entry.sf != nil {
		entry.sf.inflightBytes.Add(-int64(entry.size))
		entry.inflightActive = false
	}
	entry.sf = path
	entry.sentAt = sentAt
	entry.delivered0 = del0
	entry.deliveredTime0 = delT0
	entry.inflightActive = true
	path.inflightBytes.Add(int64(size))
	return true
}

func (bc *BondConn) entryOrphaned(seq uint32) bool {
	bc.sentMu.Lock()
	defer bc.sentMu.Unlock()
	entry, ok := bc.unacked[seq]
	return ok && entry != nil && !entry.sacked && entry.sf == nil
}

func (bc *BondConn) reattachSent(seq uint32, path *subflow, at time.Time) {
	bc.sentMu.Lock()
	if entry, ok := bc.unacked[seq]; ok && entry != nil && !entry.sacked {
		entry.sf = path
		entry.sentAt = at
	}
	bc.sentMu.Unlock()
}

func (bc *BondConn) detachChunkInflight(seq uint32, path *subflow) {
	bc.sentMu.Lock()
	defer bc.sentMu.Unlock()
	entry, ok := bc.unacked[seq]
	if !ok || !entry.inflightActive || entry.sf != path {
		return
	}
	path.inflightBytes.Add(-int64(entry.size))
	entry.inflightActive = false
}

func (bc *BondConn) sendChunk(sf *subflow, chunk queuedChunk) {

	if chunk.epoch != 0 && chunk.epoch != bc.sendEpoch.Load() {
		return
	}
	ack, ackSession := bc.outboundAck()
	buf, err := encodeFrame(chunk.seq, ack, ackSession, bc.session, chunk.data)
	if err != nil {
		bc.fail(fmt.Errorf("bond: encode chunk seq=%d: %w", chunk.seq, err))
		return
	}

	tried := make(map[*subflow]struct{}, 2)
	if sf != nil {
		tried[sf] = struct{}{}
	}
	path := sf
	var lastErr error
	var firstFailure time.Time

	for {
		if bc.terminalErr() != nil || bc.isClosed() {
			return
		}
		if chunk.epoch != 0 && chunk.epoch != bc.sendEpoch.Load() {

			return
		}
		if !firstFailure.IsZero() && time.Since(firstFailure) > bc.effectiveSendBudget() {
			bc.fail(fmt.Errorf(
				"bond: chunk seq=%d lost: no subflow could send it for %s (last error: %v)",
				chunk.seq, bc.effectiveSendBudget(), lastErr))
			return
		}
		if path != nil && bc.sched.isDead(path) {

			path = nil
		}

		if path == nil || !path.fits(len(chunk.data)) {
			if path != nil {
				lastErr = fmt.Errorf("frame of %d bytes does not fit tube %s", len(chunk.data), path.name)
			}
			alt := bc.sched.pickAlive(tried)
			if alt != nil {
				if !alt.fits(len(chunk.data)) {

					bc.fail(fmt.Errorf("bond: chunk seq=%d does not fit any tube (%d bytes)", chunk.seq, len(buf)))
					return
				}
				tried[alt] = struct{}{}
				path = alt
				continue
			}
			if firstFailure.IsZero() {
				firstFailure = time.Now()
			}

		} else {
			sendWait := path.sendTimeout()
			if budget := bc.effectiveSendBudget(); budget > 0 && sendWait > budget {
				sendWait = budget
			}
			if !firstFailure.IsZero() {
				if remaining := bc.effectiveSendBudget() - time.Since(firstFailure); remaining < sendWait {
					sendWait = remaining
				}
			}
			if sendWait <= 0 {
				continue
			}
			tube, gen, sendCtx, cancel := path.bindSend(bc.ctx, sendWait)

			if chunk.kind == chunkPrimary {
				del0, delT0 := path.metrics.deliverySnapshot()
				bc.attachChunkInflight(chunk.seq, path, len(chunk.data), time.Now(), del0, delT0)
			} else if chunk.kind == chunkRetransmit && bc.entryOrphaned(chunk.seq) {

				bc.reattachSent(chunk.seq, path, time.Now())
			}

			err := tube.Send(sendCtx, buf)
			cancel()
			if err == nil {
				path.sentBytes.Add(int64(len(chunk.data)))
				if chunk.kind == chunkPrimary {
					bc.totalPrimaryBytes.Add(int64(len(chunk.data)))
					path.lastDataFail.Store(0)
				} else if chunk.kind == chunkRetransmit {
					bc.totalRetransmitBytes.Add(int64(len(chunk.data)))
					bc.retransmitCount.Add(1)
					path.lastDataFail.Store(0)
				}

				if !bc.sched.isDead(path) {
					bc.sched.noteSendSuccess(path)
				}
				return
			}

			if chunk.kind == chunkPrimary {
				bc.detachChunkInflight(chunk.seq, path)
				bc.signalSched()
			}

			if bc.ctx.Err() != nil || bc.isClosed() {
				return
			}
			if chunk.epoch != 0 && chunk.epoch != bc.sendEpoch.Load() {
				return
			}

			if path.generation() != gen {

				lastErr = err
				path = nil
				tried = make(map[*subflow]struct{}, 2)
				continue
			}

			lastErr = err
			if firstFailure.IsZero() {
				firstFailure = time.Now()
			}
			if chunk.kind != chunkDuplicate {
				path.lastDataFail.Store(time.Now().UnixNano())
			}
			switch chunk.kind {
			case chunkDuplicate:

				if bc.logger != nil {
					bc.logger.Debug("bond: duplicate seq=", chunk.seq, " on ", path.name, " dropped: ", err)
				}
				return
			default:
				bc.markDead(path, err)
				if bc.logger != nil {
					bc.logger.Warn("bond: send on ", path.name, " failed: ", err)
				}
			}
			path = nil
			continue
		}

		if chunk.kind == chunkRetransmit && bc.sched.allDead() {
			if bc.logger != nil {
				bc.logger.Debug("bond: retransmit seq=", chunk.seq,
					" found no live subflow (last error: ", lastErr, ")")
			}
			return
		}

		select {
		case <-bc.closed:
			return
		case <-bc.failed:
			return
		case <-bc.ctx.Done():
			return
		case <-time.After(retransmitWaitTick):
		}

		tried = make(map[*subflow]struct{}, 2)
		path = nil
	}
}

func (bc *BondConn) readLoop(sf *subflow) {
	defer bc.wg.Done()
	progressed := false

	var exitErr error
	defer func() {
		bc.noteReaderExit(sf, progressed)
		stopping := bc.ctx.Err() != nil || bc.isClosed() || bc.terminalErr() != nil

		if !stopping {
			if exitErr == nil {
				exitErr = errSubflowReceiveStopped
			}
			if sf.lastError() == "" {

				bc.markDead(sf, exitErr)
			} else {
				bc.markDead(sf, nil)
			}

			if retryableTubeError(exitErr) {
				bc.requestTubeRestart(sf)
			}
		}

		if bc.readers.Add(-1) == 0 && !stopping && bc.sched.allDead() && bc.logger != nil {
			bc.logger.Warn("bond: every subflow reader stopped; waiting for a tube to recover")
		}
	}()

	tube, gen, readCtx := sf.bindRead(bc.ctx)
	resets := 0
	for {
		if bc.ctx.Err() != nil || bc.isClosed() || bc.terminalErr() != nil {
			return
		}
		data, err := tube.Receive(readCtx)
		if err != nil {

			if bc.ctx.Err() != nil || bc.isClosed() || bc.terminalErr() != nil {
				return
			}
			if sf.generation() != gen {

				tube, gen, readCtx = sf.bindRead(bc.ctx)
				resets = 0
				continue
			}
			if errors.Is(err, transport.ErrTransportReset) {
				resets++
				if bc.logger != nil {
					bc.logger.Warn("bond: subflow ", sf.name, " transport reset: ", err)
				}
				if resets%maxConsecutiveResets == 0 && bc.logger != nil {
					bc.logger.Warn("bond: subflow ", sf.name,
						" keeps resetting without delivering data; keeping it in the pool for a later recovery")
				}
				bc.markDead(sf, err)
				delay := time.Duration(resets) * 50 * time.Millisecond
				if delay > 500*time.Millisecond {
					delay = 500 * time.Millisecond
				}

				delay += time.Duration(mrand.Int64N(int64(50 * time.Millisecond)))
				select {
				case <-bc.ctx.Done():
					return
				case <-bc.closed:
					return
				case <-bc.failed:
					return
				case <-time.After(delay):
				}
				exitErr = err
				continue
			}
			exitErr = err
			bc.markDead(sf, err)
			if bc.logger != nil {

				if sf.errorCount.Load() <= 1 {
					bc.logger.Warn("bond: subflow ", sf.name, " receive failed: ", err)
				} else {
					bc.logger.Debug("bond: subflow ", sf.name, " receive failed: ", err)
				}
			}
			return
		}
		resets = 0
		progressed = true

		sf.recvBytes.Add(int64(len(data)))
		bc.sched.NoteRecv(sf, time.Now())
		bc.markAlive(sf)

		if len(data) == 0 {
			if bc.logger != nil {
				bc.logger.Debug("bond: ignoring empty message from ", sf.name)
			}
			continue
		}

		frame, err := decodeFrame(data)
		if err != nil {

			bc.parkTube(sf, fmt.Errorf("bond: bad frame from %s (%d bytes): %w%s",
				sf.name, len(data), err, framingHint(data)))
			return
		}
		if !bc.noteRemoteSession(frame.session) {

			continue
		}
		if bc.staleLocalAck(frame.ackSession) {

			continue
		}

		if frame.ackSession == bc.session {
			bc.ackSent(frame.ack)
		}

		if frame.isControl() {

			kind, args, ok := decodeControl(frame.payload)
			if !ok {
				if bc.logger != nil {
					bc.logger.Debug("bond: ignoring unknown control frame from ", sf.name)
				}
				continue
			}
			switch kind {
			case controlPing:
				if probeID, txMs, hasArgs := decodePingArgs(args); hasArgs {
					bc.replyPong(sf, probeID, txMs)
				}
			case controlPong:
				bc.sched.NotePong(sf, time.Now())
				if _, txMs, hasArgs := decodePingArgs(args); hasArgs {
					nowMs := bc.elapsedMs()
					rttMs := nowMs - txMs
					if rttMs < 60_000 {
						rtt := time.Duration(rttMs) * time.Millisecond
						if rtt < minSampleRTT {
							rtt = minSampleRTT
						}
						bc.sched.RecordRTT(sf, rtt)
						bc.signalSched()
					}
				}
			case controlAck:
				if highestRecv, ranges, hasArgs := decodeSackArgs(args); hasArgs {
					bc.handleSack(highestRecv, ranges)
				}
			case controlNack:
				bc.handleNack(args)
			}
			continue
		}
		bc.deliver(frame.seq, frame.payload)
	}
}

func (bc *BondConn) parkTube(sf *subflow, reason error) {
	if sf == nil {
		return
	}
	bc.markDead(sf, reason)
	if bc.logger != nil {
		bc.logger.Warn(reason, "; parking the subflow and keeping the bond session alive")
	}
}

func (bc *BondConn) replyPong(sf *subflow, probeID, txMs uint32) {
	if bc.terminalErr() != nil || bc.isClosed() || bc.ctx.Err() != nil {
		return
	}
	if sf.loadTube() == nil {
		return
	}
	bc.spawn(func() {
		defer bc.wg.Done()
		tube := sf.loadTube()
		if tube == nil {
			return
		}
		ack, ackSession := bc.outboundAck()
		frame := encodeControlFrame(controlPong, bc.session, ack, ackSession, encodePingArgs(probeID, txMs))
		ctx, cancel := context.WithTimeout(bc.ctx, keepaliveSendTimeout)
		err := tube.Send(ctx, frame)
		cancel()
		if err != nil {
			bc.markDead(sf, err)
			return
		}
		bc.markAlive(sf)
	})
}

func framingHint(data []byte) string {
	switch {
	case bytes.HasPrefix(data, []byte("SPV2")):
		return " (an encrypted SPV2 frame reached bond: a subflow is encrypted twice or the peer did not unwrap its SecurePipe)"
	case bytes.HasPrefix(data, []byte("TUN1")):
		return " (raw TUN1 frame reached bond: the peer is not using bond framing; check the multi strategy)"
	default:
		return ""
	}
}

func (bc *BondConn) deliver(seq uint32, payload []byte) {
	bc.mu.Lock()

	if seq < bc.recvSeq {
		bc.mu.Unlock()
		return
	}
	if _, exists := bc.reorder[seq]; exists {
		bc.mu.Unlock()
		return
	}

	softLimit := bc.maxReorder * reorderSoftLimitRatio
	if softLimit < bc.maxReorder {
		softLimit = bc.maxReorder
	}
	if seq != bc.recvSeq && len(bc.reorder) >= softLimit {
		expected := bc.recvSeq
		bc.mu.Unlock()
		bc.fail(fmt.Errorf("bond: reorder buffer overflow at seq=%d (expected %d)", seq, expected))
		return
	}

	bc.reorder[seq] = payload
	if seq > bc.highestRecvSeq {
		bc.highestRecvSeq = seq
	}
	bc.unackedRecvCount++
	newGap := false
	if seq != bc.recvSeq && bc.gapSince.IsZero() {
		bc.gapSince = time.Now()
		newGap = true
	}

	deliveredBytes := 0
	needAck := false
	urgentGap := false
	ready := false

	for {
		queued := 0
		for {
			next, ok := bc.reorder[bc.recvSeq]
			if !ok {
				break
			}
			if !bc.enqueueReadyLocked(next) {
				break
			}
			delete(bc.reorder, bc.recvSeq)
			bc.recvSeq++
			deliveredBytes += len(next)
			queued++
		}
		if queued > 0 {
			bc.recvAckState.Store(ackState(bc.recvSeq, bc.remoteSession))
			ready = true
		}
		if len(bc.reorder) == 0 {
			bc.gapSince = time.Time{}
		}
		needAck = needAck || bc.unackedRecvCount >= ackStrideChunks ||
			(len(bc.reorder) > 0 && bc.unackedRecvCount >= ackStrideChunks/2)
		urgentGap = urgentGap || len(bc.reorder) >= bc.maxReorder
		_, pending := bc.reorder[bc.recvSeq]
		bc.mu.Unlock()

		if !pending {
			break
		}

		bc.waitReadySpace()
		select {
		case <-bc.closed:
			return
		case <-bc.failed:
			return
		case <-bc.ctx.Done():
			return
		default:
		}
		bc.mu.Lock()
	}

	if deliveredBytes > 0 {
		idle.Observe(0, int64(deliveredBytes))
	}

	if needAck {
		select {
		case bc.ackSignal <- struct{}{}:
		default:
		}
	}

	if newGap || urgentGap {

		select {
		case bc.nackSignal <- struct{}{}:
		default:
		}
	}

	if ready {
		select {
		case bc.readySignal <- struct{}{}:
		default:
		}
	}
}

func ackState(ack, session uint32) uint64 {
	return uint64(ack)<<32 | uint64(session)
}

func (bc *BondConn) outboundAck() (uint32, uint32) {
	packed := bc.recvAckState.Load()
	return uint32(packed >> 32), uint32(packed)
}

func (bc *BondConn) noteRemoteSession(session uint32) bool {
	if session == 0 {
		return true
	}
	bc.mu.Lock()
	if !bc.remoteSessionSet {
		bc.remoteSession = session
		bc.remoteSessionSet = true
		bc.recvAckState.Store(ackState(bc.recvSeq, session))
		bc.mu.Unlock()
		return true
	}
	if session == bc.remoteSession {
		bc.mu.Unlock()
		return true
	}
	if _, retired := bc.retiredSessions[session]; retired {
		bc.mu.Unlock()
		return false
	}
	previous := bc.remoteSession
	bc.retireSessionLocked(previous)
	bc.mu.Unlock()

	bc.resetPeerSession(fmt.Sprintf("peer session %d -> %d", previous, session), session, true)
	return true
}

func (bc *BondConn) resetForNewPeerSession(reason string) {
	bc.resetPeerSession(reason, 0, false)
}

func (bc *BondConn) resetPeerSession(reason string, session uint32, keepSession bool) {
	if reason == "" {
		reason = "peer session changed"
	}
	if bc.ctx.Err() != nil || bc.isClosed() || bc.terminalErr() != nil {
		return
	}

	bc.mu.Lock()
	bc.reorder = make(map[uint32][]byte)
	bc.gapSince = time.Time{}
	bc.unackedRecvCount = 0
	bc.highestRecvSeq = 0
	bc.recvSeq = 0
	if keepSession {
		bc.remoteSession = session
		bc.remoteSessionSet = true
		bc.recvAckState.Store(ackState(0, session))
	} else {
		bc.remoteSession = 0
		bc.remoteSessionSet = false
		bc.recvAckState.Store(0)
	}
	bc.mu.Unlock()

	bc.readMu.Lock()
	bc.readBuf = nil
	bc.readMu.Unlock()
	bc.drainReadBuffer()
	bc.drainReadyQueue()

	dropped := bc.sched.drainQueues()
	bc.sched.cancelSends()
	bc.resetSentState()
	bc.sched.resetHealth()

	bc.signalPeerReset()
	bc.signalSched()
	bc.signalSendWindow()
	select {
	case bc.readySignal <- struct{}{}:
	default:
	}

	if bc.logger != nil {
		bc.logger.Warn("bond: new peer session (", reason, "): dropped ", dropped,
			" queued chunks and stale unacked state, reset DEAD/bw")
	}
}

func (bc *BondConn) drainReadBuffer() {
	for {
		select {
		case <-bc.readCh:
		default:
			return
		}
	}
}

func (bc *BondConn) drainReadyQueue() {
	bc.readyMu.Lock()
	bc.readyQueue = nil
	bc.readyBytes = 0
	bc.readyMu.Unlock()
	bc.signalReadySpace()
}

func (bc *BondConn) signalPeerReset() {
	bc.softReset.Store(true)
	select {
	case bc.resetSignal <- struct{}{}:
	default:
	}
}

func (bc *BondConn) takePeerReset() bool {
	return bc.softReset.Swap(false)
}

func (bc *BondConn) staleLocalAck(ackSession uint32) bool {
	if ackSession == 0 || ackSession == bc.session || len(bc.retiredLocal) == 0 {
		return false
	}
	_, retired := bc.retiredLocal[ackSession]
	return retired
}

func (bc *BondConn) retireSessionLocked(session uint32) {
	if session == 0 {
		return
	}
	if _, ok := bc.retiredSessions[session]; ok {
		return
	}
	bc.retiredSessions[session] = struct{}{}
	bc.retiredOrder = append(bc.retiredOrder, session)
	for len(bc.retiredOrder) > maxRetiredSessions {
		delete(bc.retiredSessions, bc.retiredOrder[0])
		bc.retiredOrder = bc.retiredOrder[1:]
	}
}

func (bc *BondConn) reserveChunk(data []byte) (queuedChunk, error) {
	for {
		select {
		case <-bc.closed:
			return queuedChunk{}, net.ErrClosed
		case <-bc.failed:
			return queuedChunk{}, bc.failErr
		default:
		}

		bc.sentMu.Lock()
		if bc.sentWindowOpenLocked() {
			seq := bc.sendSeq
			bc.sendSeq++
			bc.unacked[seq] = &sentEntry{
				data: data,
				size: len(data),
			}
			bc.sentBytes += len(data)
			chunk := queuedChunk{
				seq:   seq,
				data:  data,
				kind:  chunkPrimary,
				epoch: bc.sendEpoch.Load(),
			}
			bc.sentMu.Unlock()
			return chunk, nil
		}
		bc.sentMu.Unlock()

		select {
		case <-bc.closed:
			return queuedChunk{}, net.ErrClosed
		case <-bc.failed:
			return queuedChunk{}, bc.failErr
		case <-bc.ctx.Done():
			if err := bc.terminalErr(); err != nil {
				return queuedChunk{}, err
			}
			return queuedChunk{}, net.ErrClosed
		case <-bc.windowSignal:
		}
	}
}

func (bc *BondConn) dynamicWindowLimits() (maxChunks, maxBytes int) {
	maxChunks = bc.maxSentChunks
	maxBytes = bc.maxSentBytes

	if maxChunks < maxSentChunks || maxBytes < maxSentBytes {
		return maxChunks, maxBytes
	}

	subs := bc.sched.list()
	totalBW, activeMaxRTT, measured := bc.sched.totalBandwidthAndActiveMaxRTT()
	if !measured || totalBW <= 0 {

		return maxChunks, maxBytes
	}
	bdpBytes := int(2.0 * totalBW * activeMaxRTT.Seconds())

	if floor := minDynamicWindowBytes * len(subs); floor > bdpBytes {
		bdpBytes = floor
	}
	if bdpBytes < minDynamicWindowBytes {
		bdpBytes = minDynamicWindowBytes
	}
	if bdpBytes > maxDynamicWindowBytes {
		bdpBytes = maxDynamicWindowBytes
	}
	avgChunk := bc.MaxPayload()
	if avgChunk <= 0 {
		avgChunk = 12000
	}
	bdpChunks := bdpBytes / avgChunk
	if bdpChunks < minDynamicWindowChunks {
		bdpChunks = minDynamicWindowChunks
	}
	if bdpChunks > maxDynamicWindowChunks {
		bdpChunks = maxDynamicWindowChunks
	}

	if floor := minDynamicWindowChunks * len(subs); bdpChunks < floor {
		bdpChunks = floor
	}
	if bdpChunks > maxWindowChunks {
		bdpChunks = maxWindowChunks
	}
	return bdpChunks, bdpBytes
}

func (bc *BondConn) sentWindowOpenLocked() bool {
	maxChunks, maxBytes := bc.dynamicWindowLimits()
	if len(bc.unacked) >= maxChunks {
		return false
	}
	return bc.sentBytes < maxBytes || len(bc.unacked) == 0
}

func (bc *BondConn) signalSendWindow() {
	select {
	case bc.windowSignal <- struct{}{}:
	default:
	}
}

func (bc *BondConn) finishEntryLocked(entry *sentEntry, now time.Time, freeData bool) {
	if entry == nil {
		return
	}
	if entry.inflightActive && entry.sf != nil {
		entry.sf.inflightBytes.Add(-int64(entry.size))
		entry.inflightActive = false
	}
	if !entry.sacked {
		if entry.sf != nil && !entry.sentAt.IsZero() {
			bc.sched.RecordDelivery(entry.sf, entry.size, entry.sentAt, entry.delivered0, entry.deliveredTime0, entry.retransmitted)
		}
		if entry.size > 0 {
			bc.ackedBytes.Add(int64(entry.size))
		}
		entry.sacked = true
		bc.sentBytes -= entry.size
		if bc.sentBytes < 0 {
			bc.sentBytes = 0
		}
	}
	if freeData {
		entry.data = nil
	}
}

func (bc *BondConn) ackSent(ack uint32) {
	if ack == 0 {
		return
	}
	now := time.Now()
	bc.sentMu.Lock()

	if ack <= bc.sentAck || ack > bc.sendSeq {
		bc.sentMu.Unlock()
		return
	}
	if ack-bc.sentAck > uint32(len(bc.unacked)) {
		for seq, entry := range bc.unacked {
			if seq < ack {
				bc.finishEntryLocked(entry, now, true)
				delete(bc.unacked, seq)
			}
		}
	} else {
		for seq := bc.sentAck; seq != ack; seq++ {
			if entry, ok := bc.unacked[seq]; ok {
				bc.finishEntryLocked(entry, now, true)
				delete(bc.unacked, seq)
			}
		}
	}
	bc.sentAck = ack
	if ack > 0 && ack-1 > bc.highestSackedSeq {
		bc.highestSackedSeq = ack - 1
	}
	bc.sentMu.Unlock()
	bc.signalSendWindow()
	bc.signalSched()
}

func (bc *BondConn) handleSack(highestRecv uint32, ranges []sackRange) {
	now := time.Now()
	changed := false
	bc.sentMu.Lock()
	if highestRecv > bc.highestSackedSeq && highestRecv < bc.sendSeq {
		bc.highestSackedSeq = highestRecv
	}
	for _, r := range ranges {
		end := r.end
		if end >= bc.sendSeq {
			if bc.sendSeq == 0 {
				continue
			}
			end = bc.sendSeq - 1
		}
		for seq := r.start; seq <= end; seq++ {
			entry, ok := bc.unacked[seq]
			if !ok || entry.sacked {
				continue
			}
			bc.finishEntryLocked(entry, now, true)
			if seq > bc.highestSackedSeq {
				bc.highestSackedSeq = seq
			}
			changed = true
			if seq == ^uint32(0) {
				break
			}
		}
	}
	bc.sentMu.Unlock()
	if changed {
		bc.signalSendWindow()
		bc.signalSched()
	}
}

func (bc *BondConn) resetSentState() {
	bc.sentMu.Lock()
	for _, entry := range bc.unacked {
		if entry != nil && entry.inflightActive && entry.sf != nil {
			entry.sf.inflightBytes.Add(-int64(entry.size))
			entry.inflightActive = false
		}
	}
	bc.sendEpoch.Add(1)
	bc.sendSeq = 0
	bc.sentAck = 0
	bc.highestSackedSeq = 0
	bc.unacked = make(map[uint32]*sentEntry)
	bc.sentBytes = 0
	bc.sentMu.Unlock()

	bc.signalSendWindow()
	bc.signalSched()
}

func (bc *BondConn) sentChunk(seq uint32) ([]byte, uint32, bool) {
	bc.sentMu.Lock()
	defer bc.sentMu.Unlock()
	entry, ok := bc.unacked[seq]
	if !ok || entry == nil || entry.sacked || len(entry.data) == 0 {
		return nil, 0, false
	}
	return entry.data, bc.sendEpoch.Load(), true
}

func (bc *BondConn) unackedCount() int {
	bc.sentMu.Lock()
	defer bc.sentMu.Unlock()
	return len(bc.unacked)
}

func (bc *BondConn) missingSeqs() []uint32 {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	if len(bc.reorder) == 0 || bc.gapSince.IsZero() {
		return nil
	}
	highest := bc.recvSeq
	for seq := range bc.reorder {
		if seq > highest {
			highest = seq
		}
	}
	limit := bc.recvSeq + maxNackSeqs
	if limit < bc.recvSeq || limit > highest {
		limit = highest
	}
	missing := make([]uint32, 0, maxNackSeqs)
	for seq := bc.recvSeq; seq <= limit; seq++ {
		if _, ok := bc.reorder[seq]; !ok {
			missing = append(missing, seq)
		}
	}
	return missing
}

func (bc *BondConn) nackLoop() {
	defer bc.wg.Done()

	stealth.RunJitterLoopWake(bc.ctx, stealth.JitterSpec{Base: bc.nackInterval, Spread: 0.15, Min: bc.nackInterval * 3 / 4}, bc.nackSignal, func(context.Context) bool {
		select {
		case <-bc.closed:
			return false
		case <-bc.failed:
			return false
		case <-bc.ctx.Done():
			return false
		default:
		}
		bc.sendNack()
		return true
	})
}

func (bc *BondConn) sendNack() {
	if bc.terminalErr() != nil || bc.isClosed() || bc.ctx.Err() != nil {
		return
	}
	missing := bc.missingSeqs()
	if len(missing) == 0 {
		return
	}
	sf := bc.sched.pickControl()
	if sf == nil {
		return
	}
	tube := sf.loadTube()
	if tube == nil {
		return
	}
	ack, ackSession := bc.outboundAck()
	frame := encodeControlFrame(controlNack, bc.session, ack, ackSession, missing)
	ctx, cancel := context.WithTimeout(bc.ctx, writeTimeout)
	err := tube.Send(ctx, frame)
	cancel()
	if err != nil {
		bc.markDead(sf, err)
		if bc.logger != nil {
			bc.logger.Debug("bond: nack on ", sf.name, " failed: ", err)
		}
		return
	}
	bc.markAlive(sf)
	if bc.logger != nil {
		bc.logger.Debug("bond: nack seqs=", missing, " via ", sf.name)
	}
}

func (bc *BondConn) ackLoop() {
	defer bc.wg.Done()
	idleChanges := bc.idleWake()
	for {
		delay := idleLoopSleep
		bc.mu.Lock()
		pending := bc.unackedRecvCount > 0
		hasGap := len(bc.reorder) > 0
		bc.mu.Unlock()
		switch {
		case hasGap:

			delay = ackDelayMax
		case pending:
			delay = ackDelayMax / 2
		default:
			delay = bc.ackEvery(idleLoopSleep)
		}
		timer := time.NewTimer(stealth.Jitter(stealth.JitterSpec{
			Base: delay, Spread: 0.2, Min: delay / 2, Max: delay,
		}))
		select {
		case <-bc.closed:
			timer.Stop()
			return
		case <-bc.failed:
			timer.Stop()
			return
		case <-bc.ctx.Done():
			timer.Stop()
			return
		case <-bc.ackSignal:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-idleChanges:

			idleChanges = bc.idleWake()
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			continue
		case <-timer.C:
		}
		bc.sendAckFrame()
	}
}

func (bc *BondConn) buildSackSnapshot() (highestRecv uint32, ranges []sackRange, pending bool) {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	if bc.unackedRecvCount == 0 {
		return 0, nil, false
	}
	bc.unackedRecvCount = 0
	highestRecv = bc.highestRecvSeq
	if len(bc.reorder) == 0 {
		return highestRecv, nil, true
	}

	limit := bc.highestRecvSeq
	maxSpan := uint32(bc.maxReorder) * 2
	if maxSpan > 0 && limit > bc.recvSeq+maxSpan {
		limit = bc.recvSeq + maxSpan
	}

	inRange := false
	var end uint32
	for seq := limit; ; seq-- {
		_, ok := bc.reorder[seq]
		if ok && !inRange {
			end = seq
			inRange = true
		} else if !ok && inRange {
			ranges = append(ranges, sackRange{start: seq + 1, end: end})
			inRange = false
			if len(ranges) >= maxSackRanges {
				break
			}
		}
		if seq <= bc.recvSeq {
			break
		}
	}
	if inRange && len(ranges) < maxSackRanges {
		ranges = append(ranges, sackRange{start: bc.recvSeq, end: end})
	}
	return highestRecv, ranges, true
}

func (bc *BondConn) sendAckFrame() {
	if bc.terminalErr() != nil || bc.isClosed() || bc.ctx.Err() != nil {
		return
	}
	highestRecv, ranges, pending := bc.buildSackSnapshot()
	if !pending {
		return
	}
	sf := bc.sched.pickFastest(nil)
	if sf == nil {
		return
	}
	tube := sf.loadTube()
	if tube == nil {
		return
	}
	ack, ackSession := bc.outboundAck()
	frame := encodeControlFrame(controlAck, bc.session, ack, ackSession, encodeSackArgs(highestRecv, ranges))
	ctx, cancel := context.WithTimeout(bc.ctx, writeTimeout)
	err := tube.Send(ctx, frame)
	cancel()
	if err != nil {
		bc.markDead(sf, err)
		return
	}
	bc.markAlive(sf)
}

func (bc *BondConn) tlpLoop() {
	defer bc.wg.Done()
	idleChanges := bc.idleWake()
	for {
		delay := idleLoopSleep
		bc.sentMu.Lock()
		inflight := len(bc.unacked)
		span := bc.highestSackedSeq - bc.sentAck
		bc.sentMu.Unlock()
		if inflight > 0 && span > 0 {

			delay = tlpCheckInterval
		} else if inflight > 0 {
			delay = tlpCheckInterval * 2
		} else {
			delay = bc.tlpEvery(idleLoopSleep)
		}
		timer := time.NewTimer(stealth.Jitter(stealth.JitterSpec{
			Base: delay, Spread: 0.2, Min: delay / 2, Max: delay,
		}))
		select {
		case <-bc.closed:
			timer.Stop()
			return
		case <-bc.failed:
			timer.Stop()
			return
		case <-bc.ctx.Done():
			timer.Stop()
			return
		case <-bc.tlpSignal:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-idleChanges:
			idleChanges = bc.idleWake()
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			continue
		case <-timer.C:
		}
		bc.checkSpeculativeTLP()
	}
}

func (bc *BondConn) checkSpeculativeTLP() {
	now := time.Now()
	bc.sentMu.Lock()

	primaryBytes := bc.totalPrimaryBytes.Load()
	retransBytes := bc.totalRetransmitBytes.Load()
	overBudget := primaryBytes > 0 &&
		float64(retransBytes) >= float64(primaryBytes)*tlpOverheadMaxRatio

	hedgeLoadLimit := maxSentChunks
	if chunks, _ := bc.dynamicWindowLimits(); chunks > 0 {
		hedgeLoadLimit = chunks
	}
	loaded := len(bc.unacked)*2 >= hedgeLoadLimit

	oldestPerTube := make(map[*subflow]uint32, 4)
	for seq, entry := range bc.unacked {
		if entry == nil || entry.sacked || entry.retransmitted || entry.sf == nil ||
			entry.sentAt.IsZero() || len(entry.data) == 0 {
			continue
		}
		if cur, ok := oldestPerTube[entry.sf]; !ok || seq < cur {
			oldestPerTube[entry.sf] = seq
		}
	}

	start := bc.sentAck
	end := bc.highestSackedSeq
	if end < start {
		end = start
	}
	limit := start + maxTLPCandidates
	if limit < start || limit > end+1 {
		limit = end + 1
	}
	for _, seq := range oldestPerTube {
		if seq >= limit && (bc.sendSeq == 0 || seq < bc.sendSeq) {
			limit = seq + 1
		}
	}
	if bc.sendSeq != 0 && limit > bc.sendSeq {
		limit = bc.sendSeq
	}
	if limit < start {
		limit = start
	}
	type hedge struct {
		seq    uint32
		data   []byte
		epoch  uint32
		origSF *subflow
		byAge  bool
	}
	var hedges []hedge
	for seq := start; seq < limit; seq++ {
		entry, ok := bc.unacked[seq]
		if !ok || entry == nil || entry.sacked || len(entry.data) == 0 {
			continue
		}
		if entry.sf == nil {
			continue
		}
		if entry.retransmitted || entry.sentAt.IsZero() {
			continue
		}
		origSF := entry.sf
		age := now.Sub(entry.sentAt)
		rto := bc.sched.rtoFor(origSF)
		overdue := age > rto

		byAge := false
		if !overdue && origSF.metrics.lossRate() <= hedgeLossCeiling &&
			!bc.sched.isDelivering(origSF, now, hedgeProgressWindow) {
			srtt, rttvar, minRTT, samples := origSF.metrics.rttStats(now)
			if samples > 0 {
				hedgeAfter := time.Duration(float64(minRTT) * hedgeAfterFactor)

				if floor := srtt + rttvar; hedgeAfter < floor {
					hedgeAfter = floor
				}
				if hedgeAfter > 0 && age > hedgeAfter {
					byAge = true
				}
			}
		}

		reorderSpan := 0
		if bc.highestSackedSeq > seq {
			reorderSpan = int(bc.highestSackedSeq - seq)
		}
		holPressure := seq == bc.sentAck &&
			reorderSpan > (bc.maxReorder*65)/100 && age > 50*time.Millisecond
		if !overdue && !holPressure && !byAge {
			continue
		}

		if byAge && loaded && seq != bc.sentAck && oldestPerTube[origSF] != seq {
			continue
		}

		if !overdue && overBudget {
			continue
		}
		if overBudget && seq != bc.sentAck {
			continue
		}
		hedges = append(hedges, hedge{
			seq: seq, data: entry.data, epoch: bc.sendEpoch.Load(),
			origSF: origSF, byAge: byAge,
		})
		entry.retransmitted = true
		entry.sentAt = now
		entry.lastResend = now
		bc.sched.RecordLoss(origSF)
		if len(hedges) >= maxTLPHedges {
			break
		}
	}
	bc.sentMu.Unlock()

	if len(hedges) == 0 {
		return
	}
	for _, h := range hedges {
		fastSF := bc.sched.pickFastest(h.origSF)
		if fastSF == nil {
			fastSF = bc.sched.pickFastest(nil)
		}
		if fastSF == nil {
			return
		}
		if h.byAge {
			bc.totalHedgeBytes.Add(int64(len(h.data)))
			bc.hedgeCount.Add(1)
		}
		h := h
		bc.spawnTracked(func() {
			bc.sendChunk(fastSF, queuedChunk{seq: h.seq, data: h.data, kind: chunkRetransmit, epoch: h.epoch})
		})
	}
	bc.signalSched()
	bc.signalSendWindow()
}

func (bc *BondConn) AckedBytes() int64 {
	if bc == nil {
		return 0
	}
	return bc.ackedBytes.Load()
}

func (bc *BondConn) HedgeBytes() int64 {
	if bc == nil {
		return 0
	}
	return bc.totalHedgeBytes.Load()
}

func (bc *BondConn) HedgeCount() int64 {
	if bc == nil {
		return 0
	}
	return bc.hedgeCount.Load()
}

type Metrics struct {
	Tubes           []SubflowSnapshot
	HedgeBytes      int64
	HedgeCount      int64
	RetransmitBytes int64
}

func (bc *BondConn) Metrics() Metrics {
	if bc == nil {
		return Metrics{}
	}
	return Metrics{
		Tubes:           bc.sched.Snapshot(),
		HedgeBytes:      bc.totalHedgeBytes.Load(),
		HedgeCount:      bc.hedgeCount.Load(),
		RetransmitBytes: bc.totalRetransmitBytes.Load(),
	}
}

func (bc *BondConn) handleNack(seqs []uint32) {
	if len(seqs) == 0 || bc.terminalErr() != nil || bc.isClosed() || bc.ctx.Err() != nil {
		return
	}
	select {
	case bc.nackWorkers <- struct{}{}:
	default:
		return
	}
	bc.spawn(func() {
		defer bc.wg.Done()
		defer func() { <-bc.nackWorkers }()
		now := time.Now()
		type retransmit struct {
			seq   uint32
			data  []byte
			epoch uint32
		}
		batch := make([]retransmit, 0, len(seqs))
		for _, seq := range seqs {
			if bc.terminalErr() != nil || bc.isClosed() || bc.ctx.Err() != nil {
				return
			}
			bc.sentMu.Lock()
			entry, ok := bc.unacked[seq]
			if !ok || entry == nil || entry.sacked || len(entry.data) == 0 {
				bc.sentMu.Unlock()
				continue
			}
			origSF := entry.sf
			sentAt := entry.sentAt

			if origSF != nil && bc.sched.isDead(origSF) {

				origSF = nil
			}
			if origSF != nil && !sentAt.IsZero() {
				if expDelay, measured := bc.sched.expectedNackDelay(origSF); measured && now.Sub(sentAt) < expDelay {
					bc.sentMu.Unlock()
					continue
				}

				if now.Sub(sentAt) > 2*bc.sched.rtoFor(origSF) {

					if !bc.sched.hasRecentInbound(origSF, stragglerQuarantine/3) {
						bc.sched.Quarantine(origSF, stragglerQuarantine)
					}
				}
			}

			if entry.retransmitted {

				last := sentAt
				if last.IsZero() {
					last = entry.lastResend
				}
				if !last.IsZero() {
					gap := bc.sched.rtoFor(origSF) / 2
					if gap < minRetransmitGap {
						gap = minRetransmitGap
					}
					if now.Sub(last) < gap {
						bc.sentMu.Unlock()
						continue
					}
				}
			}
			entry.retransmitted = true
			entry.lastResend = now
			entry.sentAt = now
			if origSF != nil {
				bc.sched.RecordLoss(origSF)
			}
			data := entry.data
			epoch := bc.sendEpoch.Load()
			bc.sentMu.Unlock()
			batch = append(batch, retransmit{seq: seq, data: data, epoch: epoch})
		}
		if len(batch) == 0 {
			return
		}

		workers := len(batch)
		if workers > maxRetransmitWorkers {
			workers = maxRetransmitWorkers
		}
		if workers < 1 {
			workers = 1
		}
		work := make(chan retransmit)
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for item := range work {
					if bc.terminalErr() != nil || bc.isClosed() || bc.ctx.Err() != nil {
						return
					}
					sf := bc.sched.pickDelayAware(len(item.data), bc.maxReorder, false)
					if sf == nil {
						sf = bc.sched.pickControl()
					}
					if sf == nil {
						return
					}
					bc.sendChunk(sf, queuedChunk{seq: item.seq, data: item.data, kind: chunkRetransmit, epoch: item.epoch})
				}
			}()
		}
		for _, item := range batch {
			select {
			case work <- item:
			case <-bc.ctx.Done():
				close(work)
				wg.Wait()
				return
			}
		}
		close(work)
		wg.Wait()
		if len(batch) > 0 && bc.logger != nil {
			bc.logger.Debug("bond: retransmitted ", len(batch), " chunks after nack")
		}
		bc.signalSched()
		bc.signalSendWindow()
	})
}

func (bc *BondConn) enqueueReadyLocked(chunk []byte) bool {
	bc.readyMu.Lock()
	defer bc.readyMu.Unlock()
	if len(bc.readyQueue) >= maxReadyChunks || bc.readyBytes+len(chunk) > maxReadyQueueBytes {
		return false
	}
	bc.readyQueue = append(bc.readyQueue, chunk)
	bc.readyBytes += len(chunk)
	return true
}

func (bc *BondConn) waitReadySpace() {
	for {
		bc.readyMu.Lock()
		full := len(bc.readyQueue) >= maxReadyChunks || bc.readyBytes >= maxReadyQueueBytes
		bc.readyMu.Unlock()
		if !full {
			return
		}
		select {
		case <-bc.closed:
			return
		case <-bc.failed:
			return
		case <-bc.ctx.Done():
			return
		case <-bc.readySpace:
		}
	}
}

func (bc *BondConn) signalReadySpace() {
	select {
	case bc.readySpace <- struct{}{}:
	default:
	}
}

func (bc *BondConn) dequeueReady() []byte {
	bc.readyMu.Lock()
	if len(bc.readyQueue) == 0 {
		bc.readyMu.Unlock()
		return nil
	}
	chunk := bc.readyQueue[0]
	bc.readyQueue[0] = nil
	bc.readyQueue = bc.readyQueue[1:]
	bc.readyBytes -= len(chunk)
	if bc.readyBytes < 0 {
		bc.readyBytes = 0
	}
	bc.readyMu.Unlock()
	bc.signalReadySpace()
	return chunk
}

func (bc *BondConn) dispatchLoop() {
	defer bc.wg.Done()
	for {
		if chunk := bc.dequeueReady(); chunk != nil {
			select {
			case bc.readCh <- chunk:
				continue
			case <-bc.closed:
				return
			case <-bc.failed:
				return
			case <-bc.ctx.Done():
				return
			}
		}
		select {
		case <-bc.closed:
			return
		case <-bc.failed:
			return
		case <-bc.ctx.Done():
			return
		case <-bc.readySignal:
		}
	}
}

func (bc *BondConn) gapLoop() {
	defer bc.wg.Done()

	tick := bc.gapTimeout / 4
	if tick < minGapTick {
		tick = minGapTick
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()

	for {
		select {
		case <-bc.closed:
			return
		case <-bc.failed:
			return
		case <-bc.ctx.Done():
			return
		case <-ticker.C:
		}

		bc.mu.Lock()
		var (
			since    time.Time
			expected uint32
			buffered int
		)
		if len(bc.reorder) > 0 && !bc.gapSince.IsZero() {
			since = bc.gapSince
			expected = bc.recvSeq
			buffered = len(bc.reorder)
		}
		bc.mu.Unlock()

		if since.IsZero() {
			continue
		}
		if time.Since(since) > bc.gapTimeout && bc.networkGraceUntil.Load() <= time.Now().UnixNano() {
			bc.fail(fmt.Errorf("bond: chunk seq=%d lost after %s (buffered %d chunks)",
				expected, bc.gapTimeout, buffered))
			return
		}
	}
}

func (bc *BondConn) Write(p []byte) (int, error) {
	return bc.WriteContext(context.Background(), p)
}

func (bc *BondConn) WriteContext(ctx context.Context, p []byte) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(p) == 0 {
		return 0, nil
	}
	if err := bc.terminalErr(); err != nil {
		return 0, err
	}
	select {
	case <-bc.closed:
		return 0, net.ErrClosed
	default:
	}

	idle.Observe(int64(len(p)), 0)

	total := 0

	for len(p) > 0 {
		select {
		case <-ctx.Done():
			return total, ctx.Err()
		default:
		}
		limit := bc.MaxPayload()
		n := len(p)
		if n > limit {
			n = limit
		}
		data := make([]byte, n)
		copy(data, p[:n])
		p = p[n:]

		chunk, err := bc.reserveChunk(data)
		if err != nil {
			return total, err
		}

		deadline := time.Now().Add(bc.enqueueTimeout)
		if err := bc.enqueue(ctx, chunk, deadline); err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

func (bc *BondConn) enqueue(ctx context.Context, chunk queuedChunk, deadline time.Time) error {

	if chunk.kind == chunkPrimary && (chunk.seq == 0 || (chunk.seq < bc.warmupLimit && !bc.sched.anyConfirmed())) {
		return bc.enqueueFirst(ctx, chunk, deadline)
	}
	if len(chunk.data) <= smallDatagramBytes {
		if sf := bc.sched.pickFastestFittingLive(len(chunk.data)); sf != nil {
			if chunk.kind == chunkPrimary {
				sf.queuedBytes.Add(int64(len(chunk.data)))
			}
			select {
			case sf.queue <- chunk:
				return nil
			default:
				if chunk.kind == chunkPrimary {
					sf.queuedBytes.Add(-int64(len(chunk.data)))
				}

				if bc.spawnTracked(func() { bc.sendChunk(sf, chunk) }) {
					return nil
				}
			}
		}
	}
	_, err := bc.enqueueChunk(ctx, chunk, deadline)
	return err
}

func (sf *subflow) sendTimeout() time.Duration {
	if sf.confirmed.Load() {
		return writeTimeout
	}
	return warmupWriteTimeout
}

func (bc *BondConn) enqueueFirst(ctx context.Context, chunk queuedChunk, deadline time.Time) error {
	primary, err := bc.enqueueChunk(ctx, chunk, deadline)
	if err != nil {
		return err
	}

	dup := chunk
	dup.kind = chunkDuplicate
	subs := bc.sched.list()
	targets := make([]*subflow, 0, len(subs))

	fanOut := !bc.sched.anyWarm()
	for _, sf := range subs {
		if sf == primary || bc.sched.isDead(sf) {
			continue
		}
		if fanOut || sf.confirmed.Load() {
			targets = append(targets, sf)
		}
	}
	copies := 0
	for _, sf := range targets {
		if sf == nil {
			continue
		}
		select {
		case sf.queue <- dup:
			copies++
		default:

			sf := sf
			if bc.spawnTracked(func() { bc.sendChunk(sf, dup) }) {
				copies++
			}
		}
	}
	if bc.logger != nil {
		if copies > 0 {
			bc.logger.Debug("bond: start-up chunk seq=", chunk.seq, " duplicated on ", copies, " extra subflows")
		} else if chunk.seq == 0 {
			bc.logger.Warn("bond: first chunk seq=0 was not duplicated: the handshake relies on a single subflow")
		}
	}
	return nil
}

func (bc *BondConn) enqueueChunk(ctx context.Context, chunk queuedChunk, deadline time.Time) (*subflow, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var noTubeWait time.Time
	for {
		select {
		case <-bc.closed:
			return nil, net.ErrClosed
		case <-bc.failed:
			return nil, bc.failErr
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-bc.ctx.Done():
			if err := bc.terminalErr(); err != nil {
				return nil, err
			}
			return nil, net.ErrClosed
		default:
		}

		if sf := bc.sched.pickDelayAware(len(chunk.data), bc.maxReorder, chunk.seq < bc.warmupLimit); sf != nil {
			if chunk.kind == chunkPrimary {
				sf.queuedBytes.Add(int64(len(chunk.data)))
			}
			select {
			case sf.queue <- chunk:
				return sf, nil
			default:
				if chunk.kind == chunkPrimary {
					sf.queuedBytes.Add(-int64(len(chunk.data)))
				}
				continue
			}
		}

		if bc.sched.hasSubflows() && bc.sched.allDead() {

			if noTubeWait.IsZero() {
				noTubeWait = time.Now()
			}
			if time.Since(noTubeWait) < noTubeEnqueueGrace {
				select {
				case <-bc.closed:
					return nil, net.ErrClosed
				case <-bc.failed:
					return nil, bc.failErr
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-bc.ctx.Done():
					if err := bc.terminalErr(); err != nil {
						return nil, err
					}
					return nil, net.ErrClosed
				case <-bc.schedSignal:
				case <-time.After(enqueueWaitTick):
				}
				continue
			}
			return nil, fmt.Errorf("%w: bond: all subflows dead", transport.ErrTransportReset)
		}
		noTubeWait = time.Time{}
		if bc.sched.hasSubflows() && !bc.sched.anyAliveFits(len(chunk.data)) {
			return nil, fmt.Errorf("bond: chunk of %d bytes does not fit any live tube", len(chunk.data))
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("%w: bond: enqueue timeout (all queues full)", transport.ErrTransportReset)
		}

		select {
		case <-bc.closed:
			return nil, net.ErrClosed
		case <-bc.failed:
			return nil, bc.failErr
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-bc.ctx.Done():
			if err := bc.terminalErr(); err != nil {
				return nil, err
			}
			return nil, net.ErrClosed
		case <-bc.schedSignal:
		case <-time.After(enqueueWaitTick):
		}
	}
}

func (bc *BondConn) Read(p []byte) (int, error) {

	return bc.readContext(context.Background(), p)
}

func (bc *BondConn) ReadContext(ctx context.Context, p []byte) (int, error) {
	return bc.readContext(ctx, p)
}

func (bc *BondConn) readContext(ctx context.Context, p []byte) (int, error) {
	bc.readMu.Lock()
	if len(bc.readBuf) > 0 {
		n := copy(p, bc.readBuf)
		bc.readBuf = bc.readBuf[n:]
		bc.readMu.Unlock()
		return n, nil
	}
	bc.readMu.Unlock()

	if err := bc.terminalErr(); err != nil {
		select {
		case buffered := <-bc.readErr:
			if buffered != nil {
				return 0, buffered
			}
		default:
		}
		return 0, err
	}

	if bc.takePeerReset() {
		return 0, errPeerSessionReset
	}

	select {
	case err := <-bc.readErr:
		return 0, err
	default:
	}

	for {
		select {
		case data, ok := <-bc.readCh:
			if !ok {
				return 0, io.EOF
			}
			n := copy(p, data)
			if n < len(data) {
				bc.readMu.Lock()
				bc.readBuf = data[n:]
				bc.readMu.Unlock()
			}
			return n, nil
		case err := <-bc.readErr:
			return 0, err
		case <-bc.resetSignal:

			if bc.takePeerReset() {
				return 0, errPeerSessionReset
			}
		case <-bc.failed:
			return 0, bc.failErr
		case <-bc.closed:
			return 0, net.ErrClosed
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

func (bc *BondConn) statsLoop() {
	defer bc.wg.Done()
	ticker := time.NewTicker(samplePeriod)
	defer ticker.Stop()

	prev := make(map[string]int64)
	for {
		select {
		case <-bc.closed:
			return
		case <-bc.failed:
			return
		case <-bc.ctx.Done():
			return
		case <-ticker.C:
		}
		if bc.logger == nil || bc.idleState() != idle.Active {

			continue
		}

		snaps := bc.sched.Snapshot()
		parts := make([]string, 0, len(snaps))
		for _, s := range snaps {
			rate := (s.SentBytes - prev[s.Name]) / int64(samplePeriod/time.Second)
			prev[s.Name] = s.SentBytes
			tag := ""
			if s.Dead {
				tag = " DEAD"
			} else if !s.Confirmed {
				tag = " cold"
			}
			parts = append(parts, fmt.Sprintf(
				"%s{q=%d/%d rate=%dB/s bw=%dB/s rtt=%dms loss=%.1f%% penalty=%.2f inflight=%dB%s}",
				s.Name, s.QueueLen, s.QueueCap, rate, s.BandwidthBps,
				s.SRTT.Milliseconds(), s.LossRate*100, s.StragglerPenalty,
				s.InflightBytes, tag,
			))
		}
		bc.logger.Debug("bond[stats] ", joinStrings(parts, " "),
			" unacked=", bc.unackedCount(),
			" hedge=", bc.HedgeBytes(), "B/", bc.HedgeCount(),
			" retrans=", bc.totalRetransmitBytes.Load(), "B")
	}
}

func joinStrings(parts []string, sep string) string {
	if len(parts) == 0 {
		return ""
	}
	out := parts[0]
	for _, p := range parts[1:] {
		out += sep + p
	}
	return out
}

const closeDrainTimeout = 2 * time.Second

func (bc *BondConn) Close() error {
	bc.wgMu.Lock()
	bc.stopping.Store(true)
	bc.wgMu.Unlock()
	bc.closeOnce.Do(func() {
		if bc.terminalErr() == nil {
			deadline := time.Now().Add(closeDrainTimeout)
			for time.Now().Before(deadline) {
				if bc.sched.empty() {
					break
				}
				select {
				case <-bc.ctx.Done():
				case <-time.After(5 * time.Millisecond):
				}
			}
		}
		close(bc.closed)
		bc.cancel()
	})
	bc.wg.Wait()
	return nil
}

func (bc *BondConn) LocalAddr() net.Addr                { return dummyAddr("bond") }
func (bc *BondConn) RemoteAddr() net.Addr               { return dummyAddr("bond") }
func (bc *BondConn) SetDeadline(t time.Time) error      { return nil }
func (bc *BondConn) SetReadDeadline(t time.Time) error  { return nil }
func (bc *BondConn) SetWriteDeadline(t time.Time) error { return nil }

type dummyAddr string

func (d dummyAddr) Network() string { return string(d) }
func (d dummyAddr) String() string  { return string(d) }

var _ net.Conn = (*BondConn)(nil)
