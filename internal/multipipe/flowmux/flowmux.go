package flowmux

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

const (
	coldStartFloor int64 = 1024

	probeDuration = 5 * time.Second

	softProbeEvery = 30

	fastThresholdNum = 1
	fastThresholdDen = 2

	logEvery = 15

	subflowFailCooldown = 5 * time.Second
	subflowSoftCooldown = time.Second

	rttMedianWindow   = 5
	bwPeakTicks       = 3
	scoreRefRTT       = 200 * time.Millisecond
	maxLatencyPenalty = 10.0

	fastRTTCutoff      = 150 * time.Millisecond
	slowRTTCutoff      = 250 * time.Millisecond
	errDecayHalfLife   = 30 * time.Second
	errPenaltyStrength = 0.7
	minReliability     = 0.05

	bwShareCapFactor = 1.5

	maxTubeShare = 0.6

	stragglerRTTFactor  = 2.5
	stragglerRTTFastCap = 200 * time.Millisecond
	stragglerAbsolute   = 400 * time.Millisecond

	stragglerRTTMargin = 150 * time.Millisecond

	stragglerRTTFloor = 40 * time.Millisecond

	lossyErrorRate = 1.0
)

const defaultSubflowOpenTimeout = 5 * time.Second

var subflowOpenTimeout = defaultSubflowOpenTimeout

type Config struct {
	FlushThreshold int
	FlushInterval  time.Duration
	FlushJitter    time.Duration
	SampleInterval time.Duration
	StatsTTL       time.Duration

	UserID     string
	ExitNodeID string

	Idle *idle.Controller
}

func DefaultConfig() Config {
	return Config{
		FlushThreshold: 12000,
		FlushInterval:  20 * time.Millisecond,
		FlushJitter:    10 * time.Millisecond,
		SampleInterval: time.Second,
		StatsTTL:       transport.DefaultStatsCacheTTL,
	}
}

type subflow struct {
	name      string
	transport transport.Transport
	mux       *tunnel.TunnelMultiplexer

	throughput atomic.Int64
	recentRate atomic.Int64
	active     atomic.Int64

	inflight    atomic.Int64
	totalOpened atomic.Uint64
	failUntil   atomic.Int64

	healthMu     sync.Mutex
	rttHist      [rttMedianWindow]time.Duration
	rttHistCount int
	rttHistIdx   int
	medianRTT    time.Duration
	rttvar       time.Duration
	queuedBytes  int64
	bwHist       [bwPeakTicks]int64
	bwHistIdx    int
	lastResets   uint64
	errorRate    float64

	lastSentBytes int64
	lastRecvBytes int64
	lastSampleAt  time.Time
}

type cachedLayers struct {
	at     time.Time
	layers []transport.Layer
}

type FlowMux struct {
	subMu    sync.RWMutex
	subflows []*subflow
	logger   logging.ContextLogger
	cfg      Config

	incoming    chan multiplexing.Stream
	pickCount   atomic.Uint32
	firstOpenAt atomic.Int64
	layerCache  atomic.Pointer[cachedLayers]

	ctx    context.Context
	cancel context.CancelFunc

	doneMu     sync.Mutex
	done       chan struct{}
	doneClosed bool

	stateMu  sync.Mutex
	opMu     sync.Mutex
	started  bool
	starting bool
	wg       sync.WaitGroup
}

var _ multiplexing.StreamMultiplexer = (*FlowMux)(nil)
var _ transport.Telemetry = (*FlowMux)(nil)

func (m *FlowMux) subflowList() []*subflow {
	m.subMu.RLock()
	out := make([]*subflow, len(m.subflows))
	copy(out, m.subflows)
	m.subMu.RUnlock()
	return out
}

func (m *FlowMux) removeSubflow(sf *subflow) bool {
	if sf == nil {
		return false
	}
	m.subMu.Lock()
	defer m.subMu.Unlock()
	for i, cand := range m.subflows {
		if cand != sf {
			continue
		}
		m.subflows = append(m.subflows[:i], m.subflows[i+1:]...)
		m.layerCache.Store(nil)
		return true
	}
	return false
}

func New(
	transports []transport.Transport,
	names []string,
	logger logging.ContextLogger,
	cfg Config,
) (*FlowMux, error) {
	if len(transports) == 0 {
		return nil, fmt.Errorf("flowmux: no transports")
	}
	if len(names) != len(transports) {
		return nil, fmt.Errorf("flowmux: names length mismatch")
	}
	if cfg.SampleInterval <= 0 {
		cfg.SampleInterval = 2 * time.Second
	}
	if cfg.StatsTTL <= 0 {
		cfg.StatsTTL = transport.DefaultStatsCacheTTL
	}
	m := &FlowMux{
		logger:   logger,
		cfg:      cfg,
		incoming: make(chan multiplexing.Stream, 64),
		done:     make(chan struct{}),
	}
	for i := range transports {
		tm := tunnel.New(transports[i], logger, tunnel.Config{
			FlushThreshold: cfg.FlushThreshold,
			FlushInterval:  cfg.FlushInterval,
			FlushJitter:    cfg.FlushJitter,
			UserID:         cfg.UserID,
			ExitNodeID:     cfg.ExitNodeID,
			Idle:           cfg.Idle,
		})
		m.subflows = append(m.subflows, &subflow{
			name:         names[i],
			transport:    transports[i],
			mux:          tm,
			lastSampleAt: time.Now(),
		})
	}
	return m, nil
}

func (m *FlowMux) NotifyNetworkChanged() {
	for _, sf := range m.subflowList() {
		if n, ok := sf.transport.(interface{ NotifyNetworkChanged() }); ok {
			n.NotifyNetworkChanged()
		}
	}
}

func (m *FlowMux) Start(ctx context.Context) error {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}
	m.stateMu.Lock()
	if m.started || m.starting {
		m.stateMu.Unlock()
		return nil
	}
	m.starting = true
	m.ctx, m.cancel = context.WithCancel(ctx)
	startCtx := m.ctx
	m.stateMu.Unlock()
	m.drainIncomingStreams()
	m.doneMu.Lock()
	if m.done == nil || m.doneClosed {
		m.done = make(chan struct{})
		m.doneClosed = false
	}
	m.doneMu.Unlock()

	subs := m.subflowList()
	type startResult struct {
		idx int
		sf  *subflow
		err error
	}
	results := make(chan startResult, len(subs))
	var starters sync.WaitGroup
	for i, sf := range subs {
		i, sf := i, sf
		starters.Add(1)
		go func() {
			defer starters.Done()
			results <- startResult{idx: i, sf: sf, err: sf.mux.Start(startCtx)}
		}()
	}
	starters.Wait()
	close(results)

	startErrs := make([]error, len(subs))
	var firstErr error
	for res := range results {
		if res.err != nil {
			startErrs[res.idx] = res.err
			if m.logger != nil {
				m.logger.Warn("flowmux: subflow ", res.sf.name, " failed to start, dropping it: ", res.err)
			}
			if firstErr == nil {
				firstErr = fmt.Errorf("flowmux: start %s: %w", res.sf.name, res.err)
			}
			stopCtx, cancelStop := context.WithTimeout(context.Background(), subflowOpenTimeout)
			_ = res.sf.mux.Stop(stopCtx)
			cancelStop()
			continue
		}
		if m.logger != nil {
			m.logger.Info("flowmux: subflow ", res.sf.name, " started")
		}
	}
	live := make([]*subflow, 0, len(subs))
	for i, sf := range subs {
		if startErrs[i] == nil {
			live = append(live, sf)
		}
	}
	if startCtx.Err() != nil {
		m.stateMu.Lock()
		m.starting = false
		cancel := m.cancel
		m.cancel, m.ctx = nil, nil
		m.stateMu.Unlock()
		if cancel != nil {
			cancel()
		}
		for _, started := range live {
			stopCtx, stopCancel := context.WithTimeout(context.Background(), subflowOpenTimeout)
			_ = started.mux.Stop(stopCtx)
			stopCancel()
		}
		return startCtx.Err()
	}
	if len(live) == 0 {
		m.stateMu.Lock()
		m.starting = false
		m.cancel()
		m.ctx = nil
		m.cancel = nil
		m.stateMu.Unlock()
		if firstErr == nil {
			firstErr = fmt.Errorf("flowmux: no subflow could be started")
		}
		return firstErr
	}
	m.subMu.Lock()
	m.subflows = live
	m.subMu.Unlock()
	m.stateMu.Lock()
	defer m.stateMu.Unlock()
	m.starting = false
	for _, sf := range live {
		m.wg.Add(1)
		go m.acceptLoop(sf)
	}
	m.wg.Add(1)
	go m.sampleLoop()
	m.wg.Add(1)
	go m.watchSubflows()
	m.started = true
	return nil
}

func (m *FlowMux) Stop(ctx context.Context) error {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	m.stateMu.Lock()
	defer m.stateMu.Unlock()

	if !m.started {
		m.closeDone()
		return nil
	}
	m.started = false
	m.layerCache.Store(nil)
	if m.cancel != nil {
		m.cancel()
	}
	m.wg.Wait()
	var lastErr error
	subs := m.subflowList()
	for i := len(subs) - 1; i >= 0; i-- {
		if err := subs[i].mux.Stop(ctx); err != nil {
			lastErr = err
		}
	}
	m.closeDone()
	return lastErr
}

func (m *FlowMux) Done() <-chan struct{} {
	m.doneMu.Lock()
	defer m.doneMu.Unlock()
	return m.done
}

func (m *FlowMux) closeDone() {
	m.doneMu.Lock()
	if !m.doneClosed && m.done != nil {
		m.doneClosed = true
		close(m.done)
	}
	m.doneMu.Unlock()
}

func (m *FlowMux) watchSubflows() {
	defer m.wg.Done()

	ctx := m.ctx

	type deadEvent struct {
		sf *subflow
	}
	subs := m.subflowList()
	deadCh := make(chan deadEvent, len(subs))
	var watchers sync.WaitGroup
	defer watchers.Wait()
	monitored := 0
	for _, sf := range subs {
		if sf == nil || sf.mux == nil {
			continue
		}
		done := sf.mux.Done()
		if done == nil {
			continue
		}
		monitored++
		sf := sf
		watchers.Add(1)
		go func() {
			defer watchers.Done()
			select {
			case <-done:
				select {
				case deadCh <- deadEvent{sf: sf}:
				default:
				}
			case <-ctx.Done():
			}
		}()
	}
	if monitored == 0 {
		return
	}

	remaining := monitored
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-deadCh:
			remaining--

			if m.removeSubflow(ev.sf) && m.logger != nil {
				m.logger.Warn("flowmux: subflow ", ev.sf.name,
					" terminated; removed from rotation (", remaining+1, " left)")
			}
			if remaining > 0 {
				continue
			}
			if m.logger != nil {
				m.logger.Warn("flowmux: every subflow terminated; failing the multiplexer")
			}
			m.closeDone()
			m.cancel()
			return
		}
	}
}

type IdleStats struct {
	State     string `json:"idle_state"`
	IdleFor   string `json:"idle_for"`
	IdleForMs int64  `json:"idle_for_ms"`
	ScreenOff bool   `json:"screen_off"`
}

func (m *FlowMux) IdleStats() IdleStats {
	ctl := m.cfg.Idle
	if ctl == nil {
		ctl = idle.Current()
	}
	snap := ctl.Snapshot()
	return IdleStats{
		State:     snap.State.String(),
		IdleFor:   snap.QuietFor.Round(time.Second).String(),
		IdleForMs: snap.QuietFor.Milliseconds(),
		ScreenOff: snap.ScreenOff,
	}
}

func (m *FlowMux) ActiveStreams() int {
	total := 0
	for _, sf := range m.subflowList() {
		if sf.mux != nil {
			total += sf.mux.ActiveStreams()
		}
	}
	return total
}

func (m *FlowMux) QueuedBytes() int64 {
	var total int64
	for _, sf := range m.subflowList() {
		if sf.mux != nil {
			total += sf.mux.QueuedBytes()
		}
	}
	return total
}

func (m *FlowMux) WalkLayers() []transport.Layer {
	now := time.Now()
	if cached := m.layerCache.Load(); cached != nil && now.Sub(cached.at) < m.cfg.StatsTTL {
		return cached.layers
	}
	layers := m.walkLayers()
	m.layerCache.Store(&cachedLayers{at: now, layers: layers})
	return layers
}

func (m *FlowMux) walkLayers() []transport.Layer {
	var appSent, appRecv int64
	var wires []transport.Layer
	for _, sf := range m.subflowList() {
		for _, l := range sf.mux.WalkLayers() {
			switch l.Kind {
			case "mux":
				appSent += l.Snapshot.UsefulSent
				appRecv += l.Snapshot.UsefulRecv
			case "pipe":
				if l.Name == "" {
					l.Name = sf.name
				}
				wires = append(wires, l)
			}
		}
	}
	agg := transport.Layer{
		Kind: "mux", Type: "flowmux",
		Snapshot: transport.Snapshot{
			UsefulSent: appSent, UsefulRecv: appRecv,
			Timestamp: time.Now(),
		},
	}
	return append([]transport.Layer{agg}, wires...)
}

func (m *FlowMux) OpenStream(ctx context.Context, meta map[string]any) (multiplexing.Stream, error) {
	subs := m.subflowList()
	if len(subs) == 0 {
		return nil, fmt.Errorf("flowmux: no subflow")
	}

	timeout := subflowOpenTimeout
	if timeout <= 0 {
		timeout = defaultSubflowOpenTimeout
	}
	tried := make(map[*subflow]struct{}, len(subs))
	var lastErr error
	waited := false
retry:
	for {
		sf := m.pickSubflowExcluding(tried)
		if sf == nil {
			break
		}
		tried[sf] = struct{}{}
		sf.inflight.Add(1)

		attemptCtx, cancel := context.WithTimeout(ctx, timeout)
		s, err := sf.mux.OpenStream(attemptCtx, meta)
		cancel()
		if err == nil {
			sf.inflight.Add(-1)
			sf.failUntil.Store(0)
			sf.active.Add(1)
			if m.logger != nil {
				m.logger.Info("flowmux: new stream on ", sf.name,
					" (active=", sf.active.Load(),
					" tp=", sf.throughput.Load(), " B/s)")
			}
			return &wrappedStream{Stream: s, sf: sf}, nil
		}
		lastErr = err
		sf.inflight.Add(-1)
		sf.recordError(1.0)

		cooldown := subflowSoftCooldown
		if errors.Is(err, transport.ErrTransportReset) {
			cooldown = subflowFailCooldown
		}
		sf.failUntil.Store(time.Now().Add(cooldown).UnixNano())
		if m.logger != nil {
			m.logger.Warn("flowmux: open on ", sf.name, " failed, trying another subflow: ", err)
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	if lastErr == nil && !waited {
		now := time.Now().UnixNano()
		if m.allCoolingDown(now) {

			wait := m.earliestCooldown(now)
			if wait > 0 {
				if wait > subflowFailCooldown {
					wait = subflowFailCooldown
				}
				timer := time.NewTimer(wait)
				select {
				case <-ctx.Done():
					timer.Stop()
					return nil, ctx.Err()
				case <-timer.C:
				}
				waited = true
				tried = make(map[*subflow]struct{}, len(subs))
				goto retry
			}
		}
	}
	if lastErr == nil {
		if m.allCoolingDown(time.Now().UnixNano()) {
			return nil, fmt.Errorf("flowmux: every subflow is in failure cooldown")
		}
		lastErr = fmt.Errorf("flowmux: no healthy subflow")
	}
	return nil, fmt.Errorf("flowmux: open failed on all subflows: %w", lastErr)
}

func (m *FlowMux) earliestCooldown(now int64) time.Duration {
	var best time.Duration
	for _, sf := range m.subflowList() {
		until := sf.failUntil.Load()
		if until <= now {
			continue
		}
		d := time.Duration(until - now)
		if best == 0 || d < best {
			best = d
		}
	}
	return best
}

func (m *FlowMux) pickSubflowExcluding(tried map[*subflow]struct{}) *subflow {
	sf := m.pickSubflow()
	if sf == nil {
		return nil
	}
	if _, dup := tried[sf]; !dup {
		return sf
	}
	now := time.Now().UnixNano()

	healthy := m.latencyAwareCandidates(m.candidates(now))
	for _, cand := range healthy {
		if _, dup := tried[cand]; dup {
			continue
		}
		return cand
	}

	allTried := true
	for _, cand := range healthy {
		if _, dup := tried[cand]; !dup {
			allTried = false
			break
		}
	}
	if !allTried {
		return nil
	}
	for _, cand := range m.subflowList() {
		if cand.failUntil.Load() > now {
			continue
		}
		if cand.degraded() {
			continue
		}
		if _, dup := tried[cand]; !dup {
			return cand
		}
	}
	return nil
}

func (m *FlowMux) AcceptStream(ctx context.Context) (multiplexing.Stream, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case s, ok := <-m.incoming:
		if !ok {
			return nil, fmt.Errorf("flowmux: closed")
		}
		return s, nil
	}
}

type wrappedStream struct {
	multiplexing.Stream
	sf     *subflow
	closed atomic.Bool
}

func (w *wrappedStream) Read(p []byte) (int, error) {
	n, err := w.Stream.Read(p)
	if n > 0 {

		idle.Observe(0, int64(n))
	}
	if err != nil && w.closed.CompareAndSwap(false, true) {
		w.sf.active.Add(-1)
	}
	return n, err
}

func (w *wrappedStream) Write(p []byte) (int, error) {
	n, err := w.Stream.Write(p)
	if n > 0 {
		idle.Observe(int64(n), 0)
	}
	return n, err
}

func (w *wrappedStream) Close() error {
	if w.closed.CompareAndSwap(false, true) {
		w.sf.active.Add(-1)
	}
	return w.Stream.Close()
}

func (m *FlowMux) drainIncomingStreams() {
	for {
		select {
		case s := <-m.incoming:
			if err := s.Close(); err != nil {
				if m.logger != nil {
					m.logger.Debug("flowmux: drain incoming stream: ", err)
				}
			}
		default:
			return
		}
	}
}

func (m *FlowMux) acceptLoop(sf *subflow) {
	defer m.wg.Done()
	for {
		select {
		case <-m.ctx.Done():
			return
		default:
		}
		s, err := sf.mux.AcceptStream(m.ctx)
		if err != nil {
			if m.ctx.Err() != nil {
				return
			}
			if m.logger != nil {
				m.logger.Warn("flowmux: accept on ", sf.name, ": ", err)
			}
			select {
			case <-m.ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}
		sf.active.Add(1)
		sf.totalOpened.Add(1)
		wrapped := &wrappedStream{Stream: s, sf: sf}
		select {
		case m.incoming <- wrapped:
		case <-m.ctx.Done():
			_ = wrapped.Close()
			return
		}
	}
}

func (m *FlowMux) pickSubflow() *subflow {
	now := time.Now().UnixNano()
	candidates := m.latencyAwareCandidates(m.candidates(now))
	n := len(candidates)
	if n == 0 {
		if m.logger != nil {
			if m.allCoolingDown(now) {
				m.logger.Warn("flowmux: every subflow is in failure cooldown")
			} else {
				m.logger.Warn("flowmux: no subflows configured")
			}
		}
		return nil
	}
	if n == 1 {
		candidates[0].totalOpened.Add(1)
		return candidates[0]
	}

	count := m.pickCount.Add(1)
	if count == 1 {
		m.firstOpenAt.Store(time.Now().UnixNano())
	}

	firstNs := m.firstOpenAt.Load()
	if firstNs > 0 && time.Since(time.Unix(0, firstNs)) < probeDuration {
		pool := candidates

		if primed := m.measuredFastCandidates(candidates); len(primed) > 0 {
			pool = primed
		}
		sf := pool[(count-1)%uint32(len(pool))]
		sf.totalOpened.Add(1)
		return sf
	}

	if count%softProbeEvery == 0 {
		sf := candidates[rand.IntN(n)]
		sf.totalOpened.Add(1)
		if m.logger != nil {
			m.logger.Info("flowmux: soft-probe -> ", sf.name,
				" (tp=", sf.throughput.Load(), " B/s)")
		}
		return sf
	}

	return m.pickBalanced(candidates, count)
}

func (m *FlowMux) pickBalanced(candidates []*subflow, count uint32) *subflow {
	if len(candidates) == 1 {
		candidates[0].totalOpened.Add(1)
		return candidates[0]
	}
	if trimmed := m.trimOverloaded(candidates); len(trimmed) > 0 {
		candidates = trimmed
		if len(candidates) == 1 {
			candidates[0].totalOpened.Add(1)
			return candidates[0]
		}
	}
	n := len(candidates)

	var totalActive int64
	for _, sf := range candidates {
		totalActive += sf.active.Load() + sf.inflight.Load()
	}
	avgActive := float64(totalActive) / float64(n)
	if avgActive < 1 {
		avgActive = 1
	}

	scores := make([]float64, n)
	median := make([]float64, 0, n)
	for i, sf := range candidates {
		score := sf.compositeScore(avgActive)
		if score < 1 {
			score = 1
		}
		scores[i] = score
		median = append(median, score)
	}
	slices.Sort(median)
	scoreCap := median[len(median)/2] * bwShareCapFactor
	if scoreCap < 1 {
		scoreCap = 1
	}

	start := int(count-1) % n
	best := start
	bestScore := math.MaxFloat64
	for off := 0; off < n; off++ {
		i := (start + off) % n
		weight := scores[i]
		if weight > scoreCap {
			weight = scoreCap
		}
		load := float64(candidates[i].active.Load()+candidates[i].inflight.Load()) + 1
		score := load / weight
		if score < bestScore-1e-9 {
			bestScore = score
			best = i
		}
	}
	candidates[best].totalOpened.Add(1)
	return candidates[best]
}

func (m *FlowMux) trimOverloaded(candidates []*subflow) []*subflow {
	if len(candidates) <= 1 {
		return nil
	}
	var total float64
	for _, sf := range candidates {
		total += float64(sf.active.Load() + sf.inflight.Load())
	}
	if total < 3 {
		return nil
	}
	out := make([]*subflow, 0, len(candidates))
	idle := false
	for _, sf := range candidates {
		share := float64(sf.active.Load()+sf.inflight.Load()) / total
		if share < maxTubeShare {
			out = append(out, sf)
			if share <= 1.0/float64(len(candidates)) {
				idle = true
			}
		}
	}
	if len(out) == 0 || len(out) == len(candidates) || !idle {
		return nil
	}
	return out
}

func (m *FlowMux) candidates(now int64) []*subflow {
	subs := m.subflowList()
	alive := make([]*subflow, 0, len(subs))
	for _, sf := range subs {
		if sf.failUntil.Load() > now {
			continue
		}
		if sf.degraded() {
			continue
		}
		alive = append(alive, sf)
	}
	return alive
}

func (sf *subflow) degraded() bool {
	if sf == nil || sf.transport == nil {
		return false
	}
	if d, ok := sf.transport.(interface{ Degraded() bool }); ok {
		return d.Degraded()
	}
	return false
}

func (m *FlowMux) allCoolingDown(now int64) bool {
	subs := m.subflowList()
	if len(subs) == 0 {
		return false
	}
	for _, sf := range subs {
		if sf.failUntil.Load() <= now {
			return false
		}
	}
	return true
}

func (m *FlowMux) latencyAwareCandidates(candidates []*subflow) []*subflow {
	if len(candidates) == 0 {

		return nil
	}
	var best time.Duration
	for _, sf := range candidates {
		rtt := sf.rttSnapshot()
		if rtt <= 0 || sf.lossySnapshot() {
			continue
		}
		if best == 0 || rtt < best {
			best = rtt
		}
	}
	if best == 0 {
		return candidates
	}
	var threshold time.Duration
	if best < stragglerRTTFastCap {
		threshold = time.Duration(float64(best)*stragglerRTTFactor) + stragglerRTTMargin
	} else {
		threshold = stragglerAbsolute
	}
	if threshold < best {
		threshold = best
	}
	if threshold < stragglerRTTFloor {
		threshold = stragglerRTTFloor
	}
	filtered := make([]*subflow, 0, len(candidates))
	for _, sf := range candidates {
		if sf.lossySnapshot() {
			continue
		}
		rtt := sf.rttSnapshot()
		if rtt > 0 && rtt > threshold {
			continue
		}
		filtered = append(filtered, sf)
	}
	if len(filtered) == 0 {
		return candidates
	}
	return filtered
}

func (m *FlowMux) measuredFastCandidates(candidates []*subflow) []*subflow {
	var out []*subflow
	for _, sf := range candidates {
		rtt := sf.rttSnapshot()
		if rtt > 0 && rtt <= slowRTTCutoff {
			out = append(out, sf)
		}
	}
	return out
}

func (sf *subflow) rttSnapshot() time.Duration {
	sf.healthMu.Lock()
	defer sf.healthMu.Unlock()
	return sf.medianRTT
}

func (sf *subflow) lossySnapshot() bool {
	sf.healthMu.Lock()
	defer sf.healthMu.Unlock()
	return sf.errorRate > lossyErrorRate
}

func (m *FlowMux) sampleLoop() {
	defer m.wg.Done()
	ticker := time.NewTicker(m.cfg.SampleInterval)
	defer ticker.Stop()

	tick := 0
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
		}

		now := time.Now()
		for _, sf := range m.subflowList() {
			var sentBytes, recvBytes int64
			for _, l := range sf.mux.WalkLayers() {
				if l.Kind == "mux" {
					sentBytes = l.Snapshot.UsefulSent
					recvBytes = l.Snapshot.UsefulRecv
					break
				}
			}
			dt := now.Sub(sf.lastSampleAt).Seconds()
			if dt > 0 {
				dSent := sentBytes - sf.lastSentBytes
				dRecv := recvBytes - sf.lastRecvBytes
				sample := dSent
				if dRecv > sample {
					sample = dRecv
				}
				if sample < 0 {
					sample = 0
				}
				bps := int64(float64(sample) / dt)
				sf.recentRate.Store(bps)

				effBps := sf.recordBWSample(bps)
				old := sf.throughput.Load()
				sf.throughput.Store(nextBandwidthScore(old, effBps, sf.active.Load()))
				sf.updateHealth(sf.mux.Health(), time.Duration(dt*float64(time.Second)))
			}
			sf.lastSentBytes = sentBytes
			sf.lastRecvBytes = recvBytes
			sf.lastSampleAt = now
		}

		tick++
		firstNs := m.firstOpenAt.Load()
		inProbe := firstNs > 0 && time.Since(time.Unix(0, firstNs)) < probeDuration+2*time.Second
		if inProbe || tick%logEvery == 0 {
			m.logThroughputs(inProbe)
		}
	}
}

func (m *FlowMux) logThroughputs(inProbe bool) {
	tag := "steady"
	if inProbe {
		tag = "PROBE"
	}
	subs := m.subflowList()
	var totalStreams uint64
	var totalBytes int64
	for _, sf := range subs {
		totalStreams += sf.totalOpened.Load()
		for _, l := range sf.mux.WalkLayers() {
			if l.Kind == "mux" {
				totalBytes += l.Snapshot.UsefulSent + l.Snapshot.UsefulRecv
				break
			}
		}
	}

	var maxTP int64
	for _, sf := range subs {
		if tp := sf.throughput.Load(); tp > maxTP {
			maxTP = tp
		}
	}
	threshold := maxTP * fastThresholdNum / fastThresholdDen

	parts := make([]string, len(subs))
	for i, sf := range subs {
		var bSent, bRecv int64
		for _, l := range sf.mux.WalkLayers() {
			if l.Kind == "mux" {
				bSent = l.Snapshot.UsefulSent
				bRecv = l.Snapshot.UsefulRecv
				break
			}
		}
		streams := sf.totalOpened.Load()
		streamShare := 0.0
		if totalStreams > 0 {
			streamShare = float64(streams) / float64(totalStreams) * 100
		}
		bytes := bSent + bRecv
		byteShare := 0.0
		if totalBytes > 0 {
			byteShare = float64(bytes) / float64(totalBytes) * 100
		}
		excluded := ""
		if sf.throughput.Load() < threshold {
			excluded = " EXCLUDED"
		}
		parts[i] = fmt.Sprintf(
			"%s{tp=%dB/s recent=%dB/s streams=%d(%.0f%%) bytes=%d(%.0f%%) active=%d%s}",
			sf.name, sf.throughput.Load(), sf.recentRate.Load(),
			streams, streamShare, bytes, byteShare, sf.active.Load(), excluded)
	}
	if m.logger != nil {
		m.logger.Info("flowmux[", tag, "] threshold=", threshold,
			"B/s: ", joinStrings(parts, " "))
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

func nextScore(old, bps int64) int64 {
	if bps <= 0 {
		return old * 3 / 4
	}
	return (old*7 + bps*3) / 10
}

func nextBandwidthScore(old, bps, active int64) int64 {
	if bps <= 0 {
		if active <= 0 {

			decayed := old * 15 / 16
			if decayed < coldStartFloor && old >= coldStartFloor {
				return coldStartFloor
			}
			return decayed
		}
		return old * 3 / 4
	}
	return (old*7 + bps*3) / 10
}

func (sf *subflow) recordBWSample(bps int64) int64 {
	sf.healthMu.Lock()
	defer sf.healthMu.Unlock()
	sf.bwHist[sf.bwHistIdx] = bps
	sf.bwHistIdx = (sf.bwHistIdx + 1) % bwPeakTicks
	if bps > 0 {
		return bps
	}

	var peak int64
	for _, v := range sf.bwHist {
		if v > peak {
			peak = v
		}
	}
	if peak > 0 {
		return peak / 2
	}
	return 0
}

func (sf *subflow) recordError(weight float64) {
	if weight <= 0 {
		return
	}
	sf.healthMu.Lock()
	sf.errorRate += weight
	sf.healthMu.Unlock()
}

func (sf *subflow) updateHealth(h tunnel.HealthSnapshot, dt time.Duration) {
	sf.healthMu.Lock()
	defer sf.healthMu.Unlock()

	if dt > 0 && sf.errorRate > 0 {
		decay := math.Pow(0.5, dt.Seconds()/errDecayHalfLife.Seconds())
		sf.errorRate *= decay
		if sf.errorRate < 1e-4 {
			sf.errorRate = 0
		}
	}

	if h.Resets > sf.lastResets {
		sf.errorRate += float64(h.Resets - sf.lastResets)
		sf.lastResets = h.Resets
	}

	sf.queuedBytes = h.QueuedBytes
	if h.SRTT > 0 {
		sf.rttHist[sf.rttHistIdx] = h.SRTT
		sf.rttHistIdx = (sf.rttHistIdx + 1) % rttMedianWindow
		if sf.rttHistCount < rttMedianWindow {
			sf.rttHistCount++
		}
		tmp := make([]time.Duration, sf.rttHistCount)
		copy(tmp, sf.rttHist[:sf.rttHistCount])
		slices.Sort(tmp)
		sf.medianRTT = tmp[len(tmp)/2]
		sf.rttvar = h.RTTVAR
	}
}

func (sf *subflow) compositeScore(avgActive float64) float64 {
	tp := sf.throughput.Load()
	active := sf.active.Load()

	sf.healthMu.Lock()
	medRTT := sf.medianRTT
	rttvar := sf.rttvar
	queued := sf.queuedBytes
	errRate := sf.errorRate
	sf.healthMu.Unlock()

	return computeCompositeScore(tp, medRTT, rttvar, active, avgActive, queued, errRate)
}

func computeCompositeScore(
	effBW int64,
	medianRTT, rttvar time.Duration,
	active int64,
	avgActive float64,
	queuedBytes int64,
	errRate float64,
) float64 {
	if effBW < coldStartFloor {
		effBW = coldStartFloor
	}
	if avgActive < 1.0 {
		avgActive = 1.0
	}

	latencyPenalty := 1.0
	if medianRTT > 0 {
		ratio := float64(medianRTT) / float64(scoreRefRTT)
		if ratio > 1 {
			latencyPenalty = 1.0 + ratio*ratio
		} else {
			latencyPenalty = 1.0 + ratio
		}
		latencyPenalty += 0.5 * float64(rttvar) / float64(scoreRefRTT)
		if latencyPenalty > maxLatencyPenalty {
			latencyPenalty = maxLatencyPenalty
		}
	}

	loadPenalty := 1.0 + 0.25*(float64(active)/avgActive)
	if queuedBytes > 0 {
		loadPenalty += 0.5 * (float64(queuedBytes) / float64(effBW))
	}

	reliability := math.Exp(-errPenaltyStrength * errRate)
	if reliability < minReliability {
		reliability = minReliability
	}

	return (float64(effBW) / (latencyPenalty * loadPenalty)) * reliability
}
