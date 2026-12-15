package bond

import (
	"context"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	queueCap = 64

	minSampleRTT = 500 * time.Microsecond
	maxSampleRTT = 30 * time.Second
	defaultSRTT  = 100 * time.Millisecond

	minBandwidthBps     = 16 * 1024.0
	defaultBandwidthBps = 1024 * 1024.0

	bwWindowBuckets  = 12
	minRTTBuckets    = 3
	minRTTBucketSpan = 10 * time.Second

	inflightBDPFactor = 1.5

	minInflightChunks = 32
	minCreditChunks   = 2
	reorderGuardRatio = 0.55

	unmeteredInflightChunks = 64

	slowArrivalSkew = 150 * time.Millisecond

	slowArrivalSkewIdle = 2 * time.Second

	interactiveArrivalSkew = 60 * time.Millisecond

	stragglerRTTFactor = 6.0

	stragglerRTTMargin = 150 * time.Millisecond

	stragglerLossLimit = 0.25

	lossDecayAfter    = 10 * time.Second
	lossDecayHalfLife = 20 * time.Second
	lossFloor         = 0.01

	stragglerRTTFloor = 40 * time.Millisecond
)

type bwSample struct {
	at   time.Time
	rate float64
}

type minRTTSample struct {
	at  time.Time
	rtt time.Duration
}

type tubeMetrics struct {
	mu sync.Mutex

	srtt       time.Duration
	rttvar     time.Duration
	rttSamples int

	minRTTHist [minRTTBuckets]minRTTSample
	minRTTIdx  int

	bwHist    [bwWindowBuckets]bwSample
	bwIdx     int
	btlBw     float64
	bwSamples int

	deliveredBytes int64
	deliveredTime  time.Time

	lossEWMA   float64
	lossOn     bool
	lossLastAt time.Time
}

func (m *tubeMetrics) recordLoss() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.lossEWMA += (1.0 - m.lossEWMA) / 8
	m.lossOn = true
	m.lossLastAt = time.Now()
}

func (m *tubeMetrics) recordSuccess() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.lossOn {
		return
	}
	m.lossEWMA -= m.lossEWMA / 8
	if m.lossEWMA < 0 {
		m.lossEWMA = 0
	}
	m.lossLastAt = time.Now()
}

func (m *tubeMetrics) lossRate() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.lossOn || m.lossEWMA <= 0 {
		return 0
	}
	if idle := time.Since(m.lossLastAt); idle > lossDecayAfter {
		decay := float64(idle-lossDecayAfter) / float64(lossDecayHalfLife)
		m.lossEWMA *= math.Pow(0.5, decay)

		m.lossLastAt = time.Now().Add(-lossDecayAfter)
		if m.lossEWMA < lossFloor {
			m.lossEWMA = 0
			m.lossOn = false
		}
	}
	return m.lossEWMA
}

func (m *tubeMetrics) recordRTT(now time.Time, rtt time.Duration) {
	if rtt < minSampleRTT {
		rtt = minSampleRTT
	}
	if rtt > maxSampleRTT {
		rtt = maxSampleRTT
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.recordRTTLocked(now, rtt)
}

func (m *tubeMetrics) recordRTTLocked(now time.Time, rtt time.Duration) {
	if rtt < minSampleRTT {
		rtt = minSampleRTT
	}
	if rtt > maxSampleRTT {
		rtt = maxSampleRTT
	}

	if m.rttSamples == 0 {
		m.srtt = rtt
		m.rttvar = rtt / 2
	} else {
		diff := m.srtt - rtt
		if diff < 0 {
			diff = -diff
		}

		m.rttvar = (3*m.rttvar + diff) / 4
		m.srtt = (7*m.srtt + rtt) / 8
	}
	m.rttSamples++

	cur := &m.minRTTHist[m.minRTTIdx]
	if cur.at.IsZero() || now.Sub(cur.at) >= minRTTBucketSpan {
		m.minRTTIdx = (m.minRTTIdx + 1) % minRTTBuckets
		m.minRTTHist[m.minRTTIdx] = minRTTSample{at: now, rtt: rtt}
	} else if rtt < cur.rtt {
		cur.rtt = rtt
	}
}

func (m *tubeMetrics) rttStats(now time.Time) (srtt, rttvar, minRTT time.Duration, samples int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rttSamples == 0 {
		return defaultSRTT, defaultSRTT / 2, defaultSRTT, 0
	}
	srtt = m.srtt
	rttvar = m.rttvar
	minRTT = srtt
	cutoff := now.Add(-minRTTBuckets * minRTTBucketSpan)
	for _, s := range m.minRTTHist {
		if !s.at.IsZero() && s.at.After(cutoff) && s.rtt > 0 && s.rtt < minRTT {
			minRTT = s.rtt
		}
	}
	return srtt, rttvar, minRTT, m.rttSamples
}

func (m *tubeMetrics) resetBandwidth() {
	m.mu.Lock()
	m.bwHist = [bwWindowBuckets]bwSample{}
	m.bwIdx = 0
	m.btlBw = 0
	m.bwSamples = 0
	m.deliveredBytes = 0
	m.deliveredTime = time.Time{}
	m.mu.Unlock()
}

func (m *tubeMetrics) deliverySnapshot() (int64, time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.deliveredBytes, m.deliveredTime
}

func (m *tubeMetrics) recordDelivery(now time.Time, size int, sentAt time.Time, delivered0 int64, deliveredTime0 time.Time, retransmitted bool) {
	if size <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	m.deliveredBytes += int64(size)
	m.deliveredTime = now

	if retransmitted {
		return
	}

	dt := now.Sub(sentAt)
	if !deliveredTime0.IsZero() {
		if ackDt := now.Sub(deliveredTime0); ackDt > dt {
			dt = ackDt
		}
	}
	if dt < minSampleRTT {
		dt = minSampleRTT
	}

	if dt <= maxSampleRTT {
		m.recordRTTLocked(now, dt)
	}

	deltaBytes := m.deliveredBytes - delivered0
	if deltaBytes < int64(size) {
		deltaBytes = int64(size)
	}
	rate := float64(deltaBytes) / dt.Seconds()
	if rate < minBandwidthBps {
		rate = minBandwidthBps
	}

	window := 2 * time.Second
	if m.rttSamples > 0 {
		if w := 6 * m.srtt; w > window {
			window = w
		}
	}
	bucketSpan := window / bwWindowBuckets
	if bucketSpan < 50*time.Millisecond {
		bucketSpan = 50 * time.Millisecond
	}

	cur := &m.bwHist[m.bwIdx]
	if cur.at.IsZero() || now.Sub(cur.at) >= bucketSpan {
		m.bwIdx = (m.bwIdx + 1) % bwWindowBuckets
		m.bwHist[m.bwIdx] = bwSample{at: now, rate: rate}
	} else if rate > cur.rate {
		cur.rate = rate
	}
	m.bwSamples++

	cutoff := now.Add(-window)
	var maxRate float64
	for _, s := range m.bwHist {
		if !s.at.IsZero() && s.at.After(cutoff) && s.rate > maxRate {
			maxRate = s.rate
		}
	}
	if maxRate > 0 {
		m.btlBw = maxRate
	}
}

func (m *tubeMetrics) bandwidth(now time.Time) (float64, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.bwSamples == 0 {
		return 0, 0
	}
	window := 2 * time.Second
	if m.rttSamples > 0 {
		if w := 6 * m.srtt; w > window {
			window = w
		}
	}
	cutoff := now.Add(-window)
	var maxRate float64
	for _, s := range m.bwHist {
		if !s.at.IsZero() && s.at.After(cutoff) && s.rate > maxRate {
			maxRate = s.rate
		}
	}
	if maxRate <= 0 {
		return 0, 0
	}
	m.btlBw = maxRate
	if maxRate < minBandwidthBps {
		maxRate = minBandwidthBps
	}
	return maxRate, m.bwSamples
}

type subflow struct {
	name string

	tubeMu   sync.Mutex
	tube     tubeLike
	tubeGen  uint32
	readerOn atomic.Bool

	readCtx    context.Context
	readCancel context.CancelFunc

	sendCtx    context.Context
	sendCancel context.CancelFunc

	queue      chan queuedChunk
	workerDone chan struct{}
	probeWake  chan struct{}

	deadUntil     atomic.Int64
	errorCount    atomic.Int64
	sentBytes     atomic.Int64
	recvBytes     atomic.Int64
	inflight      atomic.Int32
	queuedBytes   atomic.Int64
	inflightBytes atomic.Int64
	probeSeq      atomic.Uint32

	parked atomic.Bool

	everReady atomic.Bool

	restartPending atomic.Bool
	restarting     atomic.Bool
	restartBackoff atomic.Int64

	errMu   sync.Mutex
	lastErr string

	reviveAt      atomic.Int64
	reviveBackoff atomic.Int64

	restartAt atomic.Int64

	workerOn atomic.Bool

	confirmed atomic.Bool

	lastProbe    atomic.Int64
	lastDataFail atomic.Int64
	lastSendAt   atomic.Int64

	warm atomic.Bool

	probeSentAt atomic.Int64
	lastPong    atomic.Int64
	lastRecv    atomic.Int64

	quarantineUntil atomic.Int64

	metrics tubeMetrics
}

type scheduler struct {
	mu       sync.RWMutex
	subflows []*subflow
	cursor   atomic.Uint32
}

func (s *scheduler) list() []*subflow {
	s.mu.RLock()
	out := make([]*subflow, len(s.subflows))
	copy(out, s.subflows)
	s.mu.RUnlock()
	return out
}

func (s *scheduler) addSubflow(name string, tube tubeLike) *subflow {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sf := range s.subflows {
		if sf.name == name {
			if tube != nil {
				sf.swapTube(tube)
				sf.lastProbe.Store(0)
				sf.signalProbe()
			}
			return sf
		}
	}
	sf := &subflow{
		name:       name,
		tube:       tube,
		queue:      make(chan queuedChunk, queueCap),
		workerDone: make(chan struct{}),
		probeWake:  make(chan struct{}, 1),
	}
	s.subflows = append(s.subflows, sf)
	return sf
}

func (s *scheduler) hasSubflows() bool {
	s.mu.RLock()
	n := len(s.subflows)
	s.mu.RUnlock()
	return n > 0
}

func (s *scheduler) anyConfirmed() bool {
	for _, sf := range s.list() {
		if sf.confirmed.Load() && !s.isDead(sf) {
			return true
		}
	}
	return false
}

func (s *scheduler) hasConfirmedOther(except *subflow) bool {
	now := time.Now().UnixNano()
	for _, sf := range s.list() {
		if sf == except || sf.deadUntil.Load() > now {
			continue
		}
		if sf.confirmed.Load() {
			return true
		}
	}
	return false
}

func (s *scheduler) anyWarm() bool {
	for _, sf := range s.list() {
		if sf.warm.Load() && !s.isDead(sf) {
			return true
		}
	}
	return false
}

func (s *scheduler) anyAliveFits(chunkSize int) bool {
	now := time.Now().UnixNano()
	for _, sf := range s.list() {
		if sf.deadUntil.Load() > now {
			continue
		}
		if sf.degraded() {
			continue
		}
		if sf.fits(chunkSize) {
			return true
		}
	}
	return false
}

func (sf *subflow) bindRead(parent context.Context) (tubeLike, uint32, context.Context) {
	sf.tubeMu.Lock()
	if sf.readCancel != nil {
		sf.readCancel()
	}
	ctx, cancel := context.WithCancel(parent)
	sf.readCtx, sf.readCancel = ctx, cancel
	tube, gen := sf.tube, sf.tubeGen
	sf.tubeMu.Unlock()
	return tube, gen, ctx
}

func (sf *subflow) currentTube() (tubeLike, uint32) {
	sf.tubeMu.Lock()
	t, gen := sf.tube, sf.tubeGen
	sf.tubeMu.Unlock()
	return t, gen
}

func (sf *subflow) loadTube() tubeLike {
	t, _ := sf.currentTube()
	return t
}

func (sf *subflow) cancelRead() {
	sf.tubeMu.Lock()
	cancel := sf.readCancel
	sf.tubeMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (sf *subflow) bindSend(parent context.Context, timeout time.Duration) (tubeLike, uint32, context.Context, context.CancelFunc) {
	sf.tubeMu.Lock()
	tube, gen := sf.tube, sf.tubeGen
	if sf.sendCtx == nil {
		sf.sendCtx, sf.sendCancel = context.WithCancel(parent)
	}
	base := sf.sendCtx
	sf.tubeMu.Unlock()
	ctx, cancel := context.WithTimeout(base, timeout)
	return tube, gen, ctx, cancel
}

func (sf *subflow) cancelSend() {
	sf.tubeMu.Lock()
	cancel := sf.sendCancel
	sf.sendCtx = nil
	sf.sendCancel = nil
	sf.tubeMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (sf *subflow) dropQueue() int {
	if sf == nil {
		return 0
	}
	dropped := 0
	for {
		select {
		case chunk := <-sf.queue:
			dropped++
			if chunk.kind == chunkPrimary {
				sf.queuedBytes.Add(-int64(len(chunk.data)))
			}
		default:
			sf.queuedBytes.Store(0)
			return dropped
		}
	}
}

func (sf *subflow) swapTube(t tubeLike) {
	sf.tubeMu.Lock()
	sf.tube = t
	sf.tubeGen++
	cancelRead := sf.readCancel
	cancelSend := sf.sendCancel
	sf.sendCtx = nil
	sf.sendCancel = nil
	sf.tubeMu.Unlock()
	if cancelRead != nil {
		cancelRead()
	}
	if cancelSend != nil {
		cancelSend()
	}
}

func (sf *subflow) signalProbe() {
	if sf == nil || sf.probeWake == nil {
		return
	}
	select {
	case sf.probeWake <- struct{}{}:
	default:
	}
}

func (sf *subflow) generation() uint32 {
	sf.tubeMu.Lock()
	defer sf.tubeMu.Unlock()
	return sf.tubeGen
}

func (sf *subflow) maxMessageSize() int {
	tube := sf.loadTube()
	if tube == nil {
		return 0
	}
	return tube.MaxMessageSize()
}

func (sf *subflow) fits(chunkSize int) bool {
	if chunkSize <= 0 {
		return true
	}
	max := sf.maxMessageSize()
	if max <= 0 {
		return true
	}
	return chunkSize+frameHeaderSize <= max
}

func newScheduler(names []string, tubes []tubeLike) *scheduler {
	s := &scheduler{}
	for i := range tubes {
		s.subflows = append(s.subflows, &subflow{
			name:       names[i],
			tube:       tubes[i],
			queue:      make(chan queuedChunk, queueCap),
			workerDone: make(chan struct{}),
			probeWake:  make(chan struct{}, 1),
		})
	}
	return s
}

func (s *scheduler) MarkDead(sf *subflow, err error) {
	if sf == nil {
		return
	}
	if err != nil {
		sf.setLastError(err)
	}
	n := sf.errorCount.Add(1)
	shift := n - 1
	if shift < 0 {
		shift = 0
	}
	if shift > 4 {
		shift = 4
	}
	backoff := time.Second << shift
	if backoff > 10*time.Second {
		backoff = 10 * time.Second
	}
	if !sf.confirmed.Load() {

		backoff = warmupRetryBackoff << shift
		if backoff > maxWarmupRetryBackoff {
			backoff = maxWarmupRetryBackoff
		}
	}
	sf.deadUntil.Store(time.Now().Add(backoff).UnixNano())
}

func (s *scheduler) MarkParked(sf *subflow, d time.Duration) {
	if sf == nil {
		return
	}
	if d <= 0 {
		d = deadLivenessProbe
	}

	sf.errorCount.Add(1)
	sf.parked.Store(true)
	sf.deadUntil.Store(time.Now().Add(d).UnixNano())
}

func (s *scheduler) MarkAlive(sf *subflow) {
	sf.errorCount.Store(0)
	sf.deadUntil.Store(0)
	sf.parked.Store(false)
	sf.confirmed.Store(true)
	sf.everReady.Store(true)
	sf.reviveBackoff.Store(0)
	sf.reviveAt.Store(0)
	sf.quarantineUntil.Store(0)
	sf.clearLastError()
}

func (sf *subflow) setLastError(err error) {
	if sf == nil || err == nil {
		return
	}
	msg := err.Error()
	sf.errMu.Lock()
	sf.lastErr = msg
	sf.errMu.Unlock()
}

func (sf *subflow) clearLastError() {
	if sf == nil {
		return
	}
	sf.errMu.Lock()
	sf.lastErr = ""
	sf.errMu.Unlock()
}

func (sf *subflow) lastError() string {
	if sf == nil {
		return ""
	}
	sf.errMu.Lock()
	defer sf.errMu.Unlock()
	return sf.lastErr
}

func (s *scheduler) NotePong(sf *subflow, at time.Time) {
	if sf == nil {
		return
	}
	if at.IsZero() {
		at = time.Now()
	}
	sf.lastPong.Store(at.UnixNano())
}

func (s *scheduler) NoteRecv(sf *subflow, at time.Time) {
	if sf == nil {
		return
	}
	if at.IsZero() {
		at = time.Now()
	}
	sf.lastRecv.Store(at.UnixNano())
}

func (s *scheduler) NoteProbeSent(sf *subflow, at time.Time) {
	if sf == nil {
		return
	}
	if at.IsZero() {
		at = time.Now()
	}
	sf.probeSentAt.Store(at.UnixNano())
}

func (s *scheduler) LivenessExpired(sf *subflow, timeout time.Duration) bool {
	if sf == nil || timeout <= 0 {
		return false
	}
	now := time.Now()
	sent := sf.probeSentAt.Load()
	pong := sf.lastPong.Load()

	if recv := sf.lastRecv.Load(); recv != 0 && (sent == 0 || recv >= sent) &&
		now.Sub(time.Unix(0, recv)) <= timeout {
		return false
	}
	if sent == 0 {
		if pong == 0 {
			return false
		}
		return now.Sub(time.Unix(0, pong)) > timeout
	}
	if now.Sub(time.Unix(0, sent)) <= timeout {
		return false
	}
	return pong < sent
}

func (s *scheduler) hasRecentInbound(sf *subflow, window time.Duration) bool {
	if sf == nil || window <= 0 {
		return false
	}
	recv := sf.lastRecv.Load()
	if recv == 0 {
		return false
	}
	return time.Since(time.Unix(0, recv)) <= window
}

func (s *scheduler) noteSendSuccess(sf *subflow) {
	if sf == nil {
		return
	}
	sf.lastSendAt.Store(time.Now().UnixNano())
	sf.warm.Store(true)
}

func (s *scheduler) markProbeAlive(sf *subflow, hold time.Duration) {
	if sf == nil {
		return
	}
	if hold > 0 {
		if last := sf.lastDataFail.Load(); last != 0 && time.Since(time.Unix(0, last)) < hold {
			return
		}
	}
	if sf.everReady.Load() && sf.confirmed.Load() {

		sf.errorCount.Store(0)
		sf.deadUntil.Store(0)
		sf.parked.Store(false)
	}
}

func (s *scheduler) drainQueues() int {
	dropped := 0
	for _, sf := range s.list() {
		dropped += sf.dropQueue()
	}
	return dropped
}

func (s *scheduler) cancelSends() {
	for _, sf := range s.list() {
		sf.cancelSend()
	}
}

func (s *scheduler) resetHealth() {
	for _, sf := range s.list() {
		if sf.loadTube() == nil {
			continue
		}
		sf.deadUntil.Store(0)
		sf.errorCount.Store(0)
		sf.confirmed.Store(true)
		sf.reviveAt.Store(0)
		sf.reviveBackoff.Store(0)
		sf.lastProbe.Store(0)
		sf.lastDataFail.Store(0)
		sf.probeSentAt.Store(0)
		sf.lastPong.Store(0)
		sf.lastRecv.Store(0)
		sf.quarantineUntil.Store(0)
		sf.metrics.resetBandwidth()
	}
}

func (s *scheduler) MarkGone(sf *subflow) {
	if sf == nil {
		return
	}
	sf.deadUntil.Store(time.Now().Add(time.Hour).UnixNano())
	sf.confirmed.Store(false)
}

func (sf *subflow) degraded() bool {
	if sf == nil {
		return false
	}
	tube := sf.loadTube()
	if tube == nil {
		return false
	}
	d, ok := tube.(interface{ Degraded() bool })
	return ok && d.Degraded()
}

func (s *scheduler) pickNonFull(exclude *subflow, preferConfirmed bool) *subflow {
	return s.pick(exclude, nil, preferConfirmed)
}

func (s *scheduler) pickAlive(exclude map[*subflow]struct{}) *subflow {
	return s.pick(nil, exclude, true)
}

func (s *scheduler) pick(skipOne *subflow, skipSet map[*subflow]struct{}, preferConfirmed bool) *subflow {
	subs := s.list()
	if len(subs) == 0 {
		return nil
	}
	start := int(s.cursor.Add(1) - 1)
	if preferConfirmed {
		if sf := s.scan(subs, start, skipOne, skipSet, scanConfirmed); sf != nil {
			return sf
		}
	}
	return s.scan(subs, start, skipOne, skipSet, scanAny)
}

type scanFilter uint8

const (
	scanAny scanFilter = iota
	scanConfirmed
	scanMeasured
)

func (s *scheduler) scan(subs []*subflow, start int, skipOne *subflow, skipSet map[*subflow]struct{}, filter scanFilter) *subflow {
	now := time.Now()
	nowNs := now.UnixNano()
	for i := 0; i < len(subs); i++ {
		sf := subs[(start+i)%len(subs)]
		if sf == skipOne {
			continue
		}
		if skipSet != nil {
			if _, skip := skipSet[sf]; skip {
				continue
			}
		}
		if sf.deadUntil.Load() > nowNs {
			continue
		}
		if sf.degraded() {
			continue
		}
		if filter == scanConfirmed && !sf.confirmed.Load() {
			continue
		}
		if filter == scanMeasured {
			if _, _, _, samples := sf.metrics.rttStats(now); samples == 0 {
				continue
			}
		}
		if len(sf.queue) >= cap(sf.queue) {
			continue
		}
		return sf
	}
	return nil
}

func (s *scheduler) RecordRTT(sf *subflow, rtt time.Duration) {
	if sf == nil {
		return
	}
	sf.metrics.recordRTT(time.Now(), rtt)
}

func (s *scheduler) RecordDelivery(sf *subflow, size int, sentAt time.Time, delivered0 int64, deliveredTime0 time.Time, retransmitted bool) {
	if sf == nil {
		return
	}
	sf.metrics.recordDelivery(time.Now(), size, sentAt, delivered0, deliveredTime0, retransmitted)
	if !retransmitted {
		sf.metrics.recordSuccess()
	}
}

func (s *scheduler) isDelivering(sf *subflow, now time.Time, window time.Duration) bool {
	if sf == nil || window <= 0 {
		return false
	}
	_, deliveredAt := sf.metrics.deliverySnapshot()
	if deliveredAt.IsZero() {
		return false
	}
	return now.Sub(deliveredAt) <= window
}

func (s *scheduler) RecordLoss(sf *subflow) {
	if sf == nil {
		return
	}
	sf.metrics.recordLoss()
}

func (s *scheduler) Quarantine(sf *subflow, d time.Duration) {
	if sf == nil || d <= 0 {
		return
	}
	until := time.Now().Add(d).UnixNano()
	if cur := sf.quarantineUntil.Load(); cur < until {
		sf.quarantineUntil.Store(until)
	}
}

func (s *scheduler) rtoFor(sf *subflow) time.Duration {
	if sf == nil {
		return 200 * time.Millisecond
	}
	srtt, rttvar, _, samples := sf.metrics.rttStats(time.Now())
	if samples == 0 {
		return 200 * time.Millisecond
	}
	margin := 4 * rttvar
	if margin < 50*time.Millisecond {
		margin = 50 * time.Millisecond
	}
	return srtt + margin
}

func (s *scheduler) expectedNackDelay(sf *subflow) (time.Duration, bool) {
	if sf == nil {
		return 0, false
	}
	now := time.Now()
	srtt, rttvar, _, samples := sf.metrics.rttStats(now)
	if samples == 0 {
		return 0, false
	}
	fastSRTT := srtt
	nowNs := now.UnixNano()
	for _, cand := range s.list() {
		if cand.deadUntil.Load() > nowNs {
			continue
		}
		cSRTT, _, _, cSamples := cand.metrics.rttStats(now)
		if cSamples > 0 && cSRTT < fastSRTT {
			fastSRTT = cSRTT
		}
	}
	delay := srtt/2 + fastSRTT/2 + 2*rttvar

	if sf.metrics.lossRate() <= stragglerLossLimit {
		delay += 120 * time.Millisecond
	}
	return delay, true
}

func (s *scheduler) activeRTTSamples(now time.Time, nowNs int64) []time.Duration {
	out := make([]time.Duration, 0, 4)
	var fastSRTT time.Duration
	for _, sf := range s.list() {
		if sf.deadUntil.Load() > nowNs {
			continue
		}
		srtt, _, _, samples := sf.metrics.rttStats(now)
		if samples == 0 {
			continue
		}
		if fastSRTT == 0 || srtt < fastSRTT {
			fastSRTT = srtt
		}
	}
	for _, sf := range s.list() {
		if sf.deadUntil.Load() > nowNs {
			continue
		}
		if sf.degraded() {
			continue
		}
		srtt, rttvar, _, samples := sf.metrics.rttStats(now)
		if samples == 0 {
			continue
		}

		if sf.inflightBytes.Load() <= 0 {
			continue
		}

		if isStragglerRTT(srtt, fastSRTT) {
			continue
		}
		out = append(out, srtt+2*rttvar)
	}
	return out
}

func medianDuration(values []time.Duration) (time.Duration, bool) {
	if len(values) == 0 {
		return 0, false
	}
	slices.Sort(values)
	return values[len(values)/2], true
}

func (s *scheduler) totalBandwidthAndActiveMaxRTT() (totalBW float64, activeMaxRTT time.Duration, measured bool) {
	now := time.Now()
	nowNs := now.UnixNano()

	active := s.activeRTTSamples(now, nowNs)
	for _, sf := range s.list() {
		if sf.deadUntil.Load() > nowNs {
			continue
		}

		bw, bwSamples := sf.metrics.bandwidth(now)
		if bwSamples <= 0 || bw <= 0 {
			continue
		}
		measured = true
		totalBW += bw
	}
	if rtt, ok := maxDuration(active); ok {
		activeMaxRTT = rtt
	}
	if activeMaxRTT == 0 {
		activeMaxRTT = defaultSRTT
	}
	return totalBW, activeMaxRTT, measured
}

func maxDuration(values []time.Duration) (time.Duration, bool) {
	if len(values) == 0 {
		return 0, false
	}
	best := values[0]
	for _, v := range values[1:] {
		if v > best {
			best = v
		}
	}
	return best, true
}

func (s *scheduler) pickDelayAware(chunkSize, maxReorder int, preferConfirmed bool) *subflow {
	subs := s.list()
	if len(subs) == 0 {
		return nil
	}
	now := time.Now()
	nowNs := now.UnixNano()

	measured := hasMeasuredSubflow(subs, now, nowNs)

	if preferConfirmed {

		if sf := s.pickDelayAwarePass(subs, now, nowNs, chunkSize, maxReorder, scanConfirmed, measured); sf != nil {
			return sf
		}
		if sf := s.pickDelayAwarePass(subs, now, nowNs, chunkSize, maxReorder, scanMeasured, measured); sf != nil {
			return sf
		}
	}
	if sf := s.pickDelayAwarePass(subs, now, nowNs, chunkSize, maxReorder, scanAny, measured); sf != nil {
		return sf
	}

	return nil
}

func hasMeasuredSubflow(subs []*subflow, now time.Time, nowNs int64) bool {
	for _, sf := range subs {
		if sf.deadUntil.Load() > nowNs {
			continue
		}
		if sf.degraded() {
			continue
		}
		if _, _, _, samples := sf.metrics.rttStats(now); samples > 0 {
			return true
		}
	}
	return false
}

func starvedSkew(chunkSize int) time.Duration {
	if chunkSize > smallDatagramBytes {
		return slowArrivalSkewIdle
	}
	return interactiveArrivalSkew
}

func idleSkew(chunkSize int, aggregate bool) time.Duration {
	if aggregate {
		return starvedSkew(chunkSize)
	}
	return interactiveArrivalSkew
}

func (s *scheduler) pickDelayAwarePass(subs []*subflow, now time.Time, nowNs int64, chunkSize, maxReorder int, filter scanFilter, excludeUnmeasured bool) *subflow {
	if chunkSize <= 0 {
		chunkSize = 1024
	}
	type candInfo struct {
		sf         *subflow
		arrival    float64
		bw         float64
		srtt       time.Duration
		capped     bool
		demoted    bool
		measured   bool
		unmeasured bool
	}

	cands := make([]candInfo, 0, len(subs))
	var totalBW float64
	minArrival := math.MaxFloat64
	aggregate := false

	var fastSRTT time.Duration
	for _, sf := range subs {
		if sf.deadUntil.Load() > nowNs {
			continue
		}
		if sf.degraded() {
			continue
		}
		srtt, _, _, rttSamples := sf.metrics.rttStats(now)
		if rttSamples > 0 && (fastSRTT == 0 || srtt < fastSRTT) {
			fastSRTT = srtt
		}
	}

	for _, sf := range subs {
		if sf.deadUntil.Load() > nowNs {
			continue
		}
		if sf.degraded() {
			continue
		}
		if filter == scanConfirmed && !sf.confirmed.Load() {
			continue
		}
		if len(sf.queue) >= cap(sf.queue) {
			continue
		}
		if !sf.fits(chunkSize) {
			continue
		}

		srtt, rttvar, minRTT, rttSamples := sf.metrics.rttStats(now)
		if (filter == scanMeasured || excludeUnmeasured) && rttSamples == 0 {
			continue
		}
		bw, bwSamples := sf.metrics.bandwidth(now)

		unmeasured := bwSamples == 0 || bw <= 0
		if unmeasured {
			bw = defaultBandwidthBps
		}
		totalBW += bw

		queued := sf.queuedBytes.Load()
		inflight := sf.inflightBytes.Load()
		totalOutstanding := queued + inflight
		if totalOutstanding > 0 {
			aggregate = true
		}

		capped := false
		minCap := float64(minInflightChunks * chunkSize)
		if rttSamples == 0 {

			minCap = float64(unmeteredInflightChunks * chunkSize)
		}
		if rttSamples > 0 && bwSamples > 0 {

			retOWD := srtt / 2
			if fastSRTT > 0 && fastSRTT/2 < retOWD {
				retOWD = fastSRTT / 2
			}
			loopRTT := srtt/2 + retOWD + rttvar + 30*time.Millisecond

			bdpCap := inflightBDPFactor * bw * loopRTT.Seconds()
			capBytes := bdpCap
			if capBytes < minCap {
				capBytes = minCap
			}
			if float64(totalOutstanding) >= capBytes {
				capped = true
			}
		} else if len(subs) > 1 {

			if float64(totalOutstanding) >= minCap {
				capped = true
			}
		}
		if inflight == 0 && totalOutstanding < int64(minCreditChunks*chunkSize) {

			capped = false
		}

		demoted := false
		if isStragglerRTT(srtt, fastSRTT) {
			demoted = true
		} else if rttSamples > 0 && sf.metrics.lossRate() > stragglerLossLimit {

			demoted = true
		} else if until := sf.quarantineUntil.Load(); until > nowNs {
			demoted = true
		}

		wireBDP := bw * minRTT.Seconds()
		inflightExcess := float64(inflight) - wireBDP
		if inflightExcess < 0 {
			inflightExcess = 0
		}
		queueDelay := (float64(queued) + inflightExcess + float64(chunkSize)) / bw
		arrival := queueDelay + srtt.Seconds()/2.0
		if arrival < minArrival {
			minArrival = arrival
		}

		cands = append(cands, candInfo{
			sf:         sf,
			arrival:    arrival,
			bw:         bw,
			srtt:       srtt,
			capped:     capped,
			demoted:    demoted,
			measured:   rttSamples > 0,
			unmeasured: unmeasured,
		})
	}

	if len(cands) == 0 {
		return nil
	}

	anyOpen := false
	for _, c := range cands {
		if !c.capped && !c.demoted {
			anyOpen = true
			break
		}
	}
	if !anyOpen {
		best := cands[0]
		for _, c := range cands[1:] {
			if c.arrival < best.arrival {
				best = c
			}
		}
		return best.sf
	}

	fastestOpen := false
	for _, c := range cands {
		if !c.capped && !c.demoted && c.arrival <= minArrival+1e-6 {
			fastestOpen = true
			break
		}
	}

	cursorStart := int(s.cursor.Add(1)-1) % len(cands)

	if !aggregate {
		measured := false
		for _, c := range cands {
			if !c.capped && !c.demoted && !c.unmeasured {
				measured = true
				break
			}
		}
		if measured {
			filtered := cands[:0]
			for _, c := range cands {
				if c.unmeasured && !c.capped && !c.demoted {
					continue
				}
				filtered = append(filtered, c)
			}
			cands = filtered
		}
	}

	if fastestOpen {
		var starved *candInfo
		for offset := 0; offset < len(cands); offset++ {
			c := &cands[(cursorStart+offset)%len(cands)]
			if c.capped || c.demoted {
				continue
			}
			if c.arrival <= minArrival+1e-6 {
				continue
			}
			if c.arrival-minArrival > idleSkew(chunkSize, aggregate).Seconds() {
				continue
			}
			if c.sf.queuedBytes.Load() > 0 || c.sf.inflightBytes.Load() > 0 {
				continue
			}
			if starved == nil || c.arrival < starved.arrival {
				starved = c
			}
		}
		if starved != nil {
			return starved.sf
		}
	}

	bestIdx := -1
	bestArrival := math.MaxFloat64
	start := cursorStart
	for offset := 0; offset < len(cands); offset++ {
		idx := (start + offset) % len(cands)
		c := cands[idx]
		if c.capped || c.demoted {
			continue
		}
		deltaT := c.arrival - minArrival

		skew := slowArrivalSkew.Seconds()
		idleTube := c.sf.queuedBytes.Load() == 0 && c.sf.inflightBytes.Load() < int64(minInflightChunks*chunkSize)
		if idleTube {
			skew = idleSkew(chunkSize, aggregate).Seconds()
		}
		if fastestOpen && deltaT > skew {
			continue
		}
		if maxReorder > 0 && len(cands) > 1 {
			otherBW := totalBW - c.bw
			if deltaT > 0 && otherBW > 0 {
				estReorderChunks := (deltaT * otherBW) / float64(chunkSize)
				if estReorderChunks > float64(maxReorder)*reorderGuardRatio {
					skippedForReorder := c.sf.inflightBytes.Load() > 0 || c.sf.queuedBytes.Load() > 0 ||
						(deltaT > 0.25 && minArrival < 0.1)

					if skippedForReorder && !idleTube {
						continue
					}
				}
			}
		}
		if c.arrival < bestArrival {
			bestArrival = c.arrival
			bestIdx = idx
		}
	}

	if bestIdx >= 0 {
		return cands[bestIdx].sf
	}

	var openBest *candInfo
	for i := range cands {
		c := &cands[i]
		if c.capped || c.demoted {
			continue
		}
		if openBest == nil || c.arrival < openBest.arrival {
			openBest = c
		}
	}
	if openBest != nil {
		return openBest.sf
	}
	return nil
}

func (s *scheduler) pickFastest(exclude *subflow) *subflow {
	subs := s.list()
	if len(subs) == 0 {
		return nil
	}
	now := time.Now()
	nowNs := now.UnixNano()
	for pass := 0; pass < 2; pass++ {
		var best *subflow
		var bestRTT time.Duration
		for _, sf := range subs {
			if sf == exclude {
				continue
			}
			if sf.deadUntil.Load() > nowNs {
				continue
			}
			if sf.degraded() {
				continue
			}
			if pass == 0 && !sf.confirmed.Load() {
				continue
			}
			srtt, _, _, _ := sf.metrics.rttStats(now)
			if best == nil || srtt < bestRTT {
				best = sf
				bestRTT = srtt
			}
		}
		if best != nil {
			return best
		}
	}
	return nil
}

func (s *scheduler) pickFastestFittingLive(chunkSize int) *subflow {
	subs := s.list()
	if len(subs) == 0 {
		return nil
	}
	now := time.Now()
	nowNs := now.UnixNano()
	for pass := 0; pass < 3; pass++ {
		var best *subflow
		var bestArrival time.Duration
		var bestBw float64
		for _, sf := range subs {
			if sf.deadUntil.Load() > nowNs {
				continue
			}
			if sf.degraded() {
				continue
			}

			if pass < 2 && !sf.confirmed.Load() {
				continue
			}
			if pass < 2 && s.demoted(sf, subs, now, nowNs) {
				continue
			}
			if len(sf.queue) >= cap(sf.queue) {
				continue
			}
			if !sf.fits(chunkSize) {
				continue
			}
			srtt, _, _, samples := sf.metrics.rttStats(now)
			bw, bwSamples := sf.metrics.bandwidth(now)
			if pass == 0 && samples == 0 && bwSamples == 0 {
				continue
			}

			if bwSamples == 0 || bw <= 0 {
				bw = defaultBandwidthBps
			}

			arrival := s.arrivalEstimate(sf, srtt, bw, chunkSize)
			if best == nil || arrival < bestArrival || (arrival == bestArrival && bw > bestBw) {
				best = sf
				bestArrival = arrival
				bestBw = bw
			}
		}
		if best != nil {
			return best
		}
	}
	return nil
}

func (s *scheduler) arrivalEstimate(sf *subflow, srtt time.Duration, bw float64, chunkSize int) time.Duration {
	arrival := srtt / 2
	if bw <= 0 {
		return arrival
	}
	ahead := float64(sf.queuedBytes.Load() + sf.inflightBytes.Load() + int64(chunkSize))
	return arrival + time.Duration(ahead/bw*float64(time.Second))
}

func (s *scheduler) demoted(sf *subflow, subs []*subflow, now time.Time, nowNs int64) bool {
	if sf == nil {
		return false
	}
	if until := sf.quarantineUntil.Load(); until > nowNs {
		return true
	}
	srtt, _, _, samples := sf.metrics.rttStats(now)

	if samples > 0 && sf.metrics.lossRate() > stragglerLossLimit {
		return true
	}
	if samples == 0 {
		return false
	}
	var fastSRTT time.Duration
	for _, cand := range subs {
		if cand.deadUntil.Load() > nowNs {
			continue
		}
		cSRTT, _, _, cSamples := cand.metrics.rttStats(now)
		if cSamples > 0 && (fastSRTT == 0 || cSRTT < fastSRTT) {
			fastSRTT = cSRTT
		}
	}
	return isStragglerRTT(srtt, fastSRTT)
}

func isStragglerRTT(srtt, fastSRTT time.Duration) bool {
	if fastSRTT <= 0 || srtt <= 0 {
		return false
	}
	if srtt < stragglerRTTFloor {
		return false
	}
	relative := time.Duration(float64(fastSRTT)*stragglerRTTFactor) + stragglerRTTMargin
	if relative < stragglerRTTFloor {
		relative = stragglerRTTFloor
	}
	return srtt > relative
}

func (s *scheduler) pickControl() *subflow {
	if sf := s.pickFastest(nil); sf != nil {
		return sf
	}
	subs := s.list()
	if len(subs) == 0 {
		return nil
	}
	start := int(s.cursor.Add(1) - 1)
	now := time.Now().UnixNano()
	for pass := 0; pass < 2; pass++ {
		for i := 0; i < len(subs); i++ {
			sf := subs[(start+i)%len(subs)]
			if sf.deadUntil.Load() > now {
				continue
			}
			if sf.degraded() {
				continue
			}
			if pass == 0 && !sf.confirmed.Load() {
				continue
			}
			return sf
		}
	}
	return nil
}

func (s *scheduler) isDead(sf *subflow) bool {
	return sf.deadUntil.Load() > time.Now().UnixNano()
}

func (s *scheduler) empty() bool {
	for _, sf := range s.list() {
		if len(sf.queue) > 0 || sf.inflight.Load() > 0 {
			return false
		}
	}
	return true
}

func (s *scheduler) allDead() bool {
	subs := s.list()
	if len(subs) == 0 {
		return true
	}
	now := time.Now().UnixNano()
	for _, sf := range subs {
		if sf.deadUntil.Load() <= now {
			return false
		}
	}
	return true
}

type SubflowSnapshot struct {
	Name          string
	QueueLen      int
	QueueCap      int
	QueuedBytes   int64
	SentBytes     int64
	RecvBytes     int64
	Dead          bool
	Pending       int
	Confirmed     bool
	SRTT          time.Duration
	RTTVAR        time.Duration
	BandwidthBps  int64
	InflightBytes int64

	LossRate float64

	StragglerPenalty float64

	Penalty   float64
	LastError string

	Parked  bool
	Demoted bool

	EverReady bool

	Degraded bool

	Restarting bool

	LastRecv time.Time
}

func (s *scheduler) Snapshot() []SubflowSnapshot {
	now := time.Now()
	nowNs := now.UnixNano()
	subs := s.list()

	var fastSRTT time.Duration
	for _, sf := range subs {
		if sf.deadUntil.Load() > nowNs {
			continue
		}
		cSRTT, _, _, cSamples := sf.metrics.rttStats(now)
		if cSamples > 0 && (fastSRTT == 0 || cSRTT < fastSRTT) {
			fastSRTT = cSRTT
		}
	}

	out := make([]SubflowSnapshot, 0, len(subs))
	for _, sf := range subs {
		srtt, rttvar, _, samples := sf.metrics.rttStats(now)
		if samples == 0 {
			srtt = 0
			rttvar = 0
		}
		bw, bwSamples := sf.metrics.bandwidth(now)
		var bwInt int64
		if bwSamples > 0 {
			bwInt = int64(bw)
		}
		penalty := 0.0
		if fastSRTT > 0 && srtt > fastSRTT {
			penalty = float64(srtt)/float64(fastSRTT) - 1.0
		}
		dead := sf.deadUntil.Load() > nowNs
		parked := sf.parked.Load() && dead
		lastErr := sf.lastError()
		out = append(out, SubflowSnapshot{
			Name:             sf.name,
			QueueLen:         len(sf.queue),
			QueueCap:         cap(sf.queue),
			QueuedBytes:      sf.queuedBytes.Load(),
			SentBytes:        sf.sentBytes.Load(),
			RecvBytes:        sf.recvBytes.Load(),
			Dead:             dead,
			Pending:          int(sf.inflight.Load()),
			Confirmed:        sf.confirmed.Load(),
			SRTT:             srtt,
			RTTVAR:           rttvar,
			BandwidthBps:     bwInt,
			InflightBytes:    sf.inflightBytes.Load(),
			LossRate:         sf.metrics.lossRate(),
			StragglerPenalty: penalty,
			Penalty:          penalty,
			LastError:        lastErr,
			Parked:           parked,
			Demoted:          s.demoted(sf, subs, now, nowNs),
			EverReady:        sf.everReady.Load(),
			Degraded:         sf.degraded(),
			Restarting:       sf.restarting.Load() || sf.restartPending.Load(),
		})
		if ns := sf.lastRecv.Load(); ns > 0 {
			out[len(out)-1].LastRecv = time.Unix(0, ns)
		}
	}
	return out
}
