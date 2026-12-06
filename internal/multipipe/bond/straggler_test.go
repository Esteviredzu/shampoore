package bond

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestStragglerFallsOutOfDataRotation(t *testing.T) {
	s := &scheduler{}
	names := make([]string, 0, 10)
	tubes := make([]tubeLike, 0, 10)
	for i := 0; i < 10; i++ {
		names = append(names, "tube-"+string(rune('a'+i)))
		tubes = append(tubes, newFakeTube())
	}
	s = newScheduler(names, tubes)

	now := time.Now()
	for i, sf := range s.list() {
		sf.confirmed.Store(true)
		rtt := 40 * time.Millisecond
		if i == 9 {
			rtt = 2 * time.Second
		}
		for n := 0; n < 8; n++ {
			sf.metrics.recordRTT(now.Add(-time.Duration(n)*time.Second), rtt)
		}
	}
	slow := s.list()[9]

	chunk := 1200
	slowPicks := 0
	for i := 0; i < 200; i++ {
		sf := s.pickDelayAware(chunk, maxReorderChunks, true)
		if sf == nil {
			t.Fatalf("pick %d returned nil with a healthy pool", i)
		}
		if sf == slow {
			slowPicks++
		}
	}
	if slowPicks != 0 {
		t.Fatalf("the 2 s straggler was picked %d/200 times for fresh data", slowPicks)
	}

	var found bool
	for _, sf := range s.list() {
		if sf == slow {
			found = true
			if s.isDead(sf) {
				t.Fatal("the straggler was marked dead instead of demoted")
			}
		}
	}
	if !found {
		t.Fatal("the straggler was removed from the scheduler pool")
	}
}

func TestLossyTubeIsDemotedEvenWithGoodRTT(t *testing.T) {
	s := newScheduler([]string{"clean", "lossy"}, []tubeLike{newFakeTube(), newFakeTube()})
	now := time.Now()
	for _, sf := range s.list() {
		sf.confirmed.Store(true)
		for n := 0; n < 8; n++ {
			sf.metrics.recordRTT(now, 40*time.Millisecond)
		}
	}
	lossy := s.list()[1]
	for i := 0; i < 16; i++ {
		lossy.metrics.recordLoss()
	}
	if got := lossy.metrics.lossRate(); got <= stragglerLossLimit {
		t.Fatalf("lossRate = %.3f, want > %.2f", got, stragglerLossLimit)
	}

	lossyPicks := 0
	for i := 0; i < 100; i++ {
		sf := s.pickDelayAware(1200, maxReorderChunks, true)
		if sf == lossy {
			lossyPicks++
		}
	}
	if lossyPicks != 0 {
		t.Fatalf("the lossy tube was picked %d/100 times", lossyPicks)
	}

	for i := 0; i < 64; i++ {
		lossy.metrics.recordSuccess()
	}
	if got := lossy.metrics.lossRate(); got > stragglerLossLimit {
		t.Fatalf("lossRate did not decay: %.3f", got)
	}
}

func TestAllDemotedPoolStillReturnsAPath(t *testing.T) {
	s := newScheduler([]string{"a", "b"}, []tubeLike{newFakeTube(), newFakeTube()})
	now := time.Now()
	for _, sf := range s.list() {
		sf.confirmed.Store(true)
		for n := 0; n < 8; n++ {
			sf.metrics.recordRTT(now, 900*time.Millisecond)
		}
		for i := 0; i < 16; i++ {
			sf.metrics.recordLoss()
		}
	}
	if sf := s.pickDelayAware(1200, maxReorderChunks, true); sf == nil {
		t.Fatal("a fully-degraded pool must still yield the least-bad path")
	}
}

func TestDynamicWindowUsesMedianRTTAndMeasuredBandwidth(t *testing.T) {
	s := newScheduler([]string{"fast", "mid", "silo"}, []tubeLike{newFakeTube(), newFakeTube(), newFakeTube()})
	now := time.Now()
	subs := s.list()
	for i, sf := range subs {
		sf.confirmed.Store(true)
		rtt := []time.Duration{40 * time.Millisecond, 80 * time.Millisecond, 3 * time.Second}[i]
		for n := 0; n < 8; n++ {
			sf.metrics.recordRTT(now, rtt)
		}
	}

	subs[0].metrics.recordDelivery(now, 12000, now.Add(-40*time.Millisecond), 0, time.Time{}, false)
	subs[1].metrics.recordDelivery(now, 12000, now.Add(-80*time.Millisecond), 0, time.Time{}, false)
	subs[0].inflightBytes.Store(1024)
	subs[1].inflightBytes.Store(1024)
	subs[2].inflightBytes.Store(1024)

	totalBW, rtt, measured := s.totalBandwidthAndActiveMaxRTT()
	if !measured || totalBW <= 0 {
		t.Fatalf("measured=%v totalBW=%v, want a positive measured total", measured, totalBW)
	}

	if rtt > 500*time.Millisecond {
		t.Fatalf("active RTT = %s: the 3 s straggler leaked into the window", rtt)
	}
}

func TestSpeculativeTLPHedgesDeepGapsWithinBudget(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fast := newFakeTube()
	slow := newFakeTube()
	bc := newBondConn(ctx, []string{"fast", "slow"}, []tubeLike{fast, slow}, testLogger{}, defaultConnOptions())
	defer func() { _ = bc.Close() }()

	now := time.Now()
	subs := bc.sched.list()
	for _, sf := range subs {
		sf.confirmed.Store(true)
		for n := 0; n < 8; n++ {
			sf.metrics.recordRTT(now, 40*time.Millisecond)
		}
	}

	bc.sentMu.Lock()
	for seq := uint32(0); seq < 4; seq++ {
		bc.unacked[seq] = &sentEntry{
			data:   []byte("0123456789abcdef"),
			size:   16,
			sf:     subs[1],
			sentAt: now.Add(-5 * time.Second),
		}
	}
	bc.sentAck = 0
	bc.highestSackedSeq = 3
	for seq := uint32(1); seq <= 3; seq++ {
		bc.unacked[seq].sacked = true
	}
	bc.sentMu.Unlock()

	before := countControl(fast.sentFrames(), controlPing) + dataFrameCount(fast.sentFrames())
	bc.checkSpeculativeTLP()
	waitFor(t, 2*time.Second, "the stuck head to be retransmitted on the fast tube", func() bool {
		for _, frame := range fast.sentFrames() {
			decoded, err := decodeFrame(frame)
			if err != nil || decoded.isControl() {
				continue
			}
			if decoded.seq == 0 {
				return true
			}
		}
		return false
	})
	_ = before
}

type degradedTube struct {
	*fakeTube
	degraded atomic.Bool
}

func (t *degradedTube) Degraded() bool { return t.degraded.Load() }

func TestSchedulerKeepsDegradedSubflowOutOfRotation(t *testing.T) {
	bad := &degradedTube{fakeTube: newFakeTube()}
	good := newFakeTube()
	s := newScheduler([]string{"silo", "raw"}, []tubeLike{bad, good})
	now := time.Now()
	for _, sf := range s.list() {
		sf.confirmed.Store(true)
		for n := 0; n < 8; n++ {
			sf.metrics.recordRTT(now, 40*time.Millisecond)
		}
	}
	bad.degraded.Store(true)

	for i := 0; i < 100; i++ {
		sf := s.pickDelayAware(1200, maxReorderChunks, true)
		if sf == nil {
			t.Fatal("healthy tube must remain selectable")
		}
		if sf.loadTube() == bad {
			t.Fatal("degraded subflow was selected for data")
		}
	}
	if sf := s.pickControl(); sf != nil && sf.loadTube() == bad {
		t.Fatal("degraded subflow was selected for control")
	}
	if sf := s.pickFastest(nil); sf != nil && sf.loadTube() == bad {
		t.Fatal("degraded subflow was selected as fastest")
	}

	bad.degraded.Store(false)
	picked := false
	for i := 0; i < 100; i++ {
		if sf := s.pickDelayAware(1200, maxReorderChunks, true); sf != nil && sf.loadTube() == bad {
			picked = true
			break
		}
	}
	if !picked {
		t.Fatal("recovered subflow was never returned to rotation")
	}
}
