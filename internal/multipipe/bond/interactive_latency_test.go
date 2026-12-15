package bond

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/transport"
)

type latencyLink struct {
	delay time.Duration

	mu     sync.Mutex
	aQueue []tubeItem
	bQueue []tubeItem
	aReady chan struct{}
	bReady chan struct{}
	closed chan struct{}
}

func newLatencyLink(delay time.Duration) *latencyLink {
	l := &latencyLink{
		delay:  delay,
		aReady: make(chan struct{}, 1),
		bReady: make(chan struct{}, 1),
		closed: make(chan struct{}),
	}
	return l
}

func (l *latencyLink) push(q *[]tubeItem, ready chan struct{}, item tubeItem) {
	time.AfterFunc(l.delay, func() {
		select {
		case <-l.closed:
			return
		default:
		}
		l.mu.Lock()
		*q = append(*q, item)
		l.mu.Unlock()
		select {
		case ready <- struct{}{}:
		default:
		}
	})
}

func (l *latencyLink) pop(q *[]tubeItem, ready chan struct{}, ctx context.Context) ([]byte, error) {
	for {
		l.mu.Lock()
		if len(*q) > 0 {
			item := (*q)[0]
			*q = (*q)[1:]
			l.mu.Unlock()
			if item.err != nil {
				return nil, item.err
			}
			return item.data, nil
		}
		l.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ready:
		}
	}
}

func (l *latencyLink) close() { close(l.closed) }

type latencyTube struct {
	link   *latencyLink
	side   byte
	maxMsg int
}

func (t *latencyTube) Send(ctx context.Context, data []byte) error {
	cp := append([]byte(nil), data...)
	if t.side == 'a' {
		t.link.push(&t.link.bQueue, t.link.bReady, tubeItem{data: cp})
	} else {
		t.link.push(&t.link.aQueue, t.link.aReady, tubeItem{data: cp})
	}
	return nil
}

func (t *latencyTube) Receive(ctx context.Context) ([]byte, error) {
	if t.side == 'a' {
		return t.link.pop(&t.link.aQueue, t.link.aReady, ctx)
	}
	return t.link.pop(&t.link.bQueue, t.link.bReady, ctx)
}

func (t *latencyTube) MaxMessageSize() int { return t.maxMsg }

func (t *latencyTube) Start(ctx context.Context) error { return nil }
func (t *latencyTube) Stop(ctx context.Context) error  { return nil }

type interactiveLatencyResult struct {
	p50, p95, p99, max time.Duration
	slowTubeFrames     int
	fastTubeFrames     int
}

func runInteractiveLatency(t *testing.T, fastRTT, slowRTT time.Duration, chunkSize, chunks int) interactiveLatencyResult {
	t.Helper()

	fastLink := newLatencyLink(fastRTT / 2)
	slowLink := newLatencyLink(slowRTT / 2)
	t.Cleanup(fastLink.close)
	t.Cleanup(slowLink.close)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	opts := defaultConnOptions()

	opts.probeHold = 2 * fastRTT

	client := newBondConn(ctx, []string{"raw_ws", "silo"}, []tubeLike{
		&latencyTube{link: fastLink, side: 'a', maxMsg: 65536},
		&latencyTube{link: slowLink, side: 'a', maxMsg: 65536},
	}, testLogger{}, opts)
	server := newBondConn(ctx, []string{"raw_ws", "silo"}, []tubeLike{
		&latencyTube{link: fastLink, side: 'b', maxMsg: 65536},
		&latencyTube{link: slowLink, side: 'b', maxMsg: 65536},
	}, testLogger{}, opts)
	t.Cleanup(func() { _ = client.Close() })
	t.Cleanup(func() { _ = server.Close() })

	now := time.Now()
	for _, bc := range []*BondConn{client, server} {
		for i, sf := range bc.sched.list() {
			sf.confirmed.Store(true)
			rtt := fastRTT
			if i == 1 {
				rtt = slowRTT
			}
			for n := 0; n < 8; n++ {
				sf.metrics.recordRTT(now, rtt)
			}
		}
	}

	go func() {
		buf := make([]byte, 65536)
		for {
			n, err := server.Read(buf)
			if err != nil {
				return
			}
			if _, werr := server.Write(buf[:n]); werr != nil {
				return
			}
		}
	}()

	sent := make([]time.Time, chunks)
	var sentMu sync.Mutex
	received := make([]time.Duration, 0, chunks)

	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		payload := make([]byte, chunkSize)
		for i := range payload {
			payload[i] = byte(i)
		}
		for i := 0; i < chunks; i++ {
			sentMu.Lock()
			sent[i] = time.Now()
			sentMu.Unlock()
			if _, err := client.Write(payload); err != nil {
				return
			}

			deadline := time.Now().Add(5 * time.Second)
			buf := make([]byte, chunkSize)
			read := 0
			for read < chunkSize {
				n, err := client.Read(buf[read:])
				if err != nil {
					return
				}
				read += n
				if time.Now().After(deadline) {
					return
				}
			}
			sentMu.Lock()
			elapsed := time.Since(sent[i])
			sentMu.Unlock()
			received = append(received, elapsed)
		}
	}()

	select {
	case <-writerDone:
	case <-time.After(60 * time.Second):
		t.Fatal("interactive run did not finish")
	}

	sort.Slice(received, func(i, j int) bool { return received[i] < received[j] })
	if len(received) < chunks {
		t.Fatalf("completed %d/%d exchanges", len(received), chunks)
	}
	pct := func(p float64) time.Duration {
		idx := int(p*float64(len(received))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(received) {
			idx = len(received) - 1
		}
		return received[idx]
	}
	return interactiveLatencyResult{
		p50: pct(0.50), p95: pct(0.95), p99: pct(0.99), max: received[len(received)-1],
	}
}

func TestInteractiveChunksAreNotDelayedBySlowTubes(t *testing.T) {
	const (
		fastRTT = 40 * time.Millisecond
		slowRTT = 300 * time.Millisecond
	)
	res := runInteractiveLatency(t, fastRTT, slowRTT, 512, 120)
	t.Logf("interactive 512B RTT over bond: p50=%s p95=%s p99=%s max=%s",
		res.p50, res.p95, res.p99, res.max)

	if res.p50 > fastRTT+80*time.Millisecond {
		t.Fatalf("p50 interactive RTT = %s, want <= %s: interactive chunks are riding the slow tube",
			res.p50, fastRTT+80*time.Millisecond)
	}
	if res.p95 > slowRTT {
		t.Fatalf("p95 interactive RTT = %s, want < %s: a slow tube holds back in-order delivery",
			res.p95, slowRTT)
	}
}

func TestBulkChunksStillAggregateAcrossTubes(t *testing.T) {
	const (
		fastRTT = 20 * time.Millisecond
		slowRTT = 60 * time.Millisecond
	)
	fastLink := newLatencyLink(fastRTT / 2)
	slowLink := newLatencyLink(slowRTT / 2)
	t.Cleanup(fastLink.close)
	t.Cleanup(slowLink.close)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	counting := func(l *latencyLink, side byte) *countingLatencyTube {
		return &countingLatencyTube{latencyTube: latencyTube{link: l, side: side, maxMsg: 65536}}
	}
	clientFast := counting(fastLink, 'a')
	clientSlow := counting(slowLink, 'a')
	bc := newBondConn(ctx, []string{"raw_ws", "silo"}, []tubeLike{clientFast, clientSlow},
		testLogger{}, defaultConnOptions())
	t.Cleanup(func() { _ = bc.Close() })
	server := newBondConn(ctx, []string{"raw_ws", "silo"}, []tubeLike{
		counting(fastLink, 'b'), counting(slowLink, 'b'),
	}, testLogger{}, defaultConnOptions())
	t.Cleanup(func() { _ = server.Close() })

	now := time.Now()
	for _, c := range []*BondConn{bc, server} {
		for i, sf := range c.sched.list() {
			sf.confirmed.Store(true)
			rtt := fastRTT
			if i == 1 {
				rtt = slowRTT
			}
			for n := 0; n < 8; n++ {
				sf.metrics.recordRTT(now, rtt)
			}
			sf.metrics.recordDelivery(now, 12000, now.Add(-rtt), 0, time.Time{}, false)
		}
	}

	go func() {
		buf := make([]byte, 65536)
		for {
			n, err := server.Read(buf)
			if err != nil {
				return
			}
			_ = n
		}
	}()

	payload := make([]byte, 16000)
	const bulkChunks = 200
	for i := 0; i < bulkChunks; i++ {
		if _, err := bc.Write(payload); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	waitFor(t, 5*time.Second, "bulk chunks to be delivered", func() bool {
		return server.totalDelivered() >= bulkChunks
	})

	fast, slow := clientFast.dataFrames(), clientSlow.dataFrames()
	t.Logf("bulk 16KB frames: raw_ws=%d silo=%d", fast, slow)
	if slow == 0 {
		t.Fatal("the slow tube carried no bulk chunks: aggregation collapsed onto the fastest tube")
	}
}

type countingLatencyTube struct {
	latencyTube
	data atomic.Int64
}

func (c *countingLatencyTube) Send(ctx context.Context, data []byte) error {
	if frame, err := decodeFrame(data); err == nil && !frame.isControl() {
		c.data.Add(1)
	}
	return c.latencyTube.Send(ctx, data)
}

func (c *countingLatencyTube) dataFrames() int64 { return c.data.Load() }

func (bc *BondConn) totalDelivered() int {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	return int(bc.recvSeq)
}

func TestSmallChunksPreferLowestRTTOverBandwidth(t *testing.T) {
	s := newScheduler([]string{"raw_ws", "silo"}, []tubeLike{newFakeTube(), newFakeTube()})
	now := time.Now()
	fast, slow := s.list()[0], s.list()[1]
	fast.confirmed.Store(true)
	slow.confirmed.Store(true)
	for n := 0; n < 8; n++ {
		fast.metrics.recordRTT(now, 40*time.Millisecond)
		slow.metrics.recordRTT(now, 300*time.Millisecond)
	}
	fast.metrics.recordDelivery(now, 12000, now.Add(-40*time.Millisecond), 0, time.Time{}, false)
	slow.metrics.recordDelivery(now, 600000, now.Add(-300*time.Millisecond), 0, time.Time{}, false)
	bwFast, _ := fast.metrics.bandwidth(now)
	bwSlow, _ := slow.metrics.bandwidth(now)
	if bwSlow <= bwFast {
		t.Fatalf("test setup: slow tube bandwidth %.0f must exceed fast %.0f", bwSlow, bwFast)
	}

	picks := map[*subflow]int{}
	for i := 0; i < 20; i++ {
		if sf := s.pickFastestFittingLive(512); sf != nil {
			picks[sf]++
		}
	}
	if picks[slow] != 0 {
		t.Fatalf("a 512B chunk was sent %d/20 times to the 300ms tube with higher bandwidth", picks[slow])
	}
}

func TestBulkChunksStillReachTheSlowTube(t *testing.T) {
	s := newScheduler([]string{"raw_ws", "silo"}, []tubeLike{newFakeTube(), newFakeTube()})
	now := time.Now()
	fast, slow := s.list()[0], s.list()[1]
	fast.confirmed.Store(true)
	slow.confirmed.Store(true)
	for n := 0; n < 8; n++ {
		fast.metrics.recordRTT(now, 40*time.Millisecond)
		slow.metrics.recordRTT(now, 300*time.Millisecond)
	}
	fast.metrics.recordDelivery(now, 12000, now.Add(-40*time.Millisecond), 0, time.Time{}, false)
	slow.metrics.recordDelivery(now, 12000, now.Add(-300*time.Millisecond), 0, time.Time{}, false)

	const chunk = 16000
	picks := map[*subflow]int{}
	for i := 0; i < 20; i++ {
		sf := s.pickDelayAware(chunk, maxReorderChunks, false)
		if sf == nil {
			t.Fatal("pick returned nil on a healthy pool")
		}
		picks[sf]++
		sf.queuedBytes.Add(chunk)
	}
	if picks[slow] == 0 {
		t.Fatalf("16KB bulk chunks never reached the slow tube while the pool was busy (picks: fast=%d)", picks[fast])
	}
}

func TestBandwidthSampleExpires(t *testing.T) {
	m := &tubeMetrics{}
	now := time.Now()
	m.recordDelivery(now, 64*1024, now.Add(-20*time.Millisecond), 0, time.Time{}, false)

	bw, samples := m.bandwidth(now)
	if samples == 0 || bw <= 0 {
		t.Fatalf("fresh sample gave bw=%.0f samples=%d", bw, samples)
	}

	later := now.Add(time.Minute)
	bw, samples = m.bandwidth(later)
	if bw != 0 || samples != 0 {
		t.Fatalf("stale sample still reports bw=%.0f samples=%d, want 0/0", bw, samples)
	}
}

func TestUnmeasuredTubeIsNotChosenWhileThePoolIsIdle(t *testing.T) {
	s := newScheduler([]string{"raw_ws", "silo"}, []tubeLike{newFakeTube(), newFakeTube()})
	now := time.Now()
	fast, cold := s.list()[0], s.list()[1]
	fast.confirmed.Store(true)
	cold.confirmed.Store(true)
	for n := 0; n < 8; n++ {
		fast.metrics.recordRTT(now, 40*time.Millisecond)
		cold.metrics.recordRTT(now, 300*time.Millisecond)
	}

	fast.metrics.recordDelivery(now, 12000, now.Add(-40*time.Millisecond), 0, time.Time{}, false)

	for i := 0; i < 20; i++ {
		if sf := s.pickDelayAware(1200, maxReorderChunks, true); sf != fast {
			t.Fatalf("pick %d landed on %s: an unmetered tube won an idle exchange", i, sf.name)
		}
	}

	fast.inflightBytes.Store(16000)
	got := false
	for i := 0; i < 20; i++ {
		if sf := s.pickDelayAware(16000, maxReorderChunks, true); sf == cold {
			got = true
			break
		}
	}
	if !got {
		t.Fatal("a busy pool never considered the unmetered tube for a bulk chunk")
	}
}

func TestDeadTubeReleasesItsInFlightFrames(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dead := newFakeTube()
	live := newFakeTube()
	bc := newBondConn(ctx, []string{"0-livekit", "1-raw_ws"}, []tubeLike{dead, live},
		testLogger{}, defaultConnOptions())
	defer func() { _ = bc.Close() }()

	deadSF, liveSF := bc.sched.list()[0], bc.sched.list()[1]
	deadSF.confirmed.Store(true)
	liveSF.confirmed.Store(true)

	chunk, err := bc.reserveChunk([]byte("payload-1"))
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	bc.attachChunkInflight(chunk.seq, deadSF, len(chunk.data), time.Now(), 0, time.Time{})
	chunk2, err := bc.reserveChunk([]byte("payload-2"))
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	bc.attachChunkInflight(chunk2.seq, deadSF, len(chunk2.data), time.Now(), 0, time.Time{})

	if got := deadSF.inflightBytes.Load(); got == 0 {
		t.Fatal("test setup: no in-flight bytes on the tube")
	}

	bc.markDead(deadSF, transport.ErrTransportReset)

	if got := deadSF.inflightBytes.Load(); got != 0 {
		t.Fatalf("dead tube still reports %d in-flight bytes", got)
	}
	bc.sentMu.Lock()
	for _, seq := range []uint32{chunk.seq, chunk2.seq} {
		entry := bc.unacked[seq]
		if entry == nil {
			bc.sentMu.Unlock()
			t.Fatalf("seq=%d disappeared from the send window", seq)
		}
		if entry.sf != nil {
			bc.sentMu.Unlock()
			t.Fatalf("seq=%d is still bound to the dead tube", seq)
		}
		if entry.sacked {
			bc.sentMu.Unlock()
			t.Fatalf("seq=%d was marked delivered without an ack", seq)
		}
	}
	bc.sentMu.Unlock()
}

func TestReleasedFrameIsResentThroughALiveTube(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dead := newFakeTube()
	live := newFakeTube()
	bc := newBondConn(ctx, []string{"0-livekit", "1-raw_ws"}, []tubeLike{dead, live},
		testLogger{}, defaultConnOptions())
	defer func() { _ = bc.Close() }()

	deadSF := bc.sched.list()[0]
	deadSF.confirmed.Store(true)
	bc.sched.list()[1].confirmed.Store(true)

	chunk, err := bc.reserveChunk([]byte("needs-resend"))
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	bc.attachChunkInflight(chunk.seq, deadSF, len(chunk.data), time.Now(), 0, time.Time{})
	bc.markDead(deadSF, transport.ErrTransportReset)

	bc.handleNack([]uint32{chunk.seq})
	waitFor(t, 2*time.Second, "the released frame to be resent on the live tube", func() bool {
		return countSeq(live.sentFrames(), chunk.seq) >= 1
	})
}

func TestAckedBytesDriveEfficiency(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tube := newFakeTube()
	bc := newBondConn(ctx, []string{"0-raw_ws"}, []tubeLike{tube}, testLogger{}, defaultConnOptions())
	defer func() { _ = bc.Close() }()
	tubeSF := bc.sched.list()[0]
	tubeSF.confirmed.Store(true)

	chunk, err := bc.reserveChunk([]byte("delivered"))
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	bc.attachChunkInflight(chunk.seq, tubeSF, len(chunk.data), time.Now(), 0, time.Time{})

	if got := bc.AckedBytes(); got != 0 {
		t.Fatalf("acked bytes before any ack = %d, want 0", got)
	}

	bc.sentMu.Lock()
	entry := bc.unacked[chunk.seq]
	bc.finishEntryLocked(entry, time.Now(), true)
	delete(bc.unacked, chunk.seq)
	bc.sentMu.Unlock()

	if got := bc.AckedBytes(); got != int64(len(chunk.data)) {
		t.Fatalf("acked bytes after the ack = %d, want %d", got, len(chunk.data))
	}
}

func TestSnapshotEfficiencyPrefersAcked(t *testing.T) {

	s := transport.Snapshot{UsefulSent: 100, NetworkSent: 200, UsefulAcked: 50}
	if got := s.Efficiency(); got > 0.26 {
		t.Fatalf("efficiency = %.2f, want ~0.25 (acked 50 of 200 wire)", got)
	}

	plain := transport.Snapshot{UsefulSent: 100, NetworkSent: 200}
	if got := plain.Efficiency(); got < 0.49 || got > 0.51 {
		t.Fatalf("efficiency without acked = %.2f, want 0.5", got)
	}
}
