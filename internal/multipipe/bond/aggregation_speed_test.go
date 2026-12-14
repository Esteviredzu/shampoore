package bond

import (
	"context"
	"testing"
	"time"
)

func TestStarvedTubeGetsAFirstChunk(t *testing.T) {
	s := newScheduler([]string{"raw_ws", "jellyfin", "silo"}, []tubeLike{
		newFakeTube(), newFakeTube(), newFakeTube(),
	})
	now := time.Now()
	fast, mid, far := s.list()[0], s.list()[1], s.list()[2]
	for _, sf := range []*subflow{fast, mid, far} {
		sf.confirmed.Store(true)
	}
	for n := 0; n < 8; n++ {
		fast.metrics.recordRTT(now, 40*time.Millisecond)
		mid.metrics.recordRTT(now, 250*time.Millisecond)
		far.metrics.recordRTT(now, 900*time.Millisecond)
	}
	fast.metrics.recordDelivery(now, 12000, now.Add(-40*time.Millisecond), 0, time.Time{}, false)
	fast.inflightBytes.Store(1024)

	const bulkChunk = 16000
	got := map[*subflow]int{}
	for i := 0; i < 6; i++ {
		sf := s.pickDelayAware(bulkChunk, maxReorderChunks, true)
		if sf == nil {
			t.Fatal("pick returned nil on a healthy pool")
		}
		got[sf]++
		sf.inflightBytes.Store(bulkChunk)
	}

	if got[fast] == 0 {
		t.Fatal("the fast tube was never picked")
	}
	if got[mid] == 0 {
		t.Fatalf("an idle 250ms tube never received a bulk chunk (%v): bond is not aggregating", got)
	}
	if !isStragglerRTT(900*time.Millisecond, 40*time.Millisecond) && got[far] == 0 {
		t.Fatal("a non-straggler idle tube was skipped")
	}
}

func TestInteractiveChunkIsNotFedToAnIdleSlowTube(t *testing.T) {
	s := newScheduler([]string{"raw_ws", "jellyfin"}, []tubeLike{newFakeTube(), newFakeTube()})
	now := time.Now()
	fast, slow := s.list()[0], s.list()[1]
	for _, sf := range []*subflow{fast, slow} {
		sf.confirmed.Store(true)
	}
	for n := 0; n < 8; n++ {
		fast.metrics.recordRTT(now, 40*time.Millisecond)
		slow.metrics.recordRTT(now, 250*time.Millisecond)
	}
	fast.metrics.recordDelivery(now, 12000, now.Add(-40*time.Millisecond), 0, time.Time{}, false)
	slow.metrics.recordDelivery(now, 12000, now.Add(-250*time.Millisecond), 0, time.Time{}, false)

	picks := map[*subflow]int{}
	for i := 0; i < 50; i++ {
		sf := s.pickDelayAware(1200, maxReorderChunks, true)
		if sf == nil {
			t.Fatal("pick returned nil on a healthy pool")
		}
		picks[sf]++
	}
	if picks[slow] != 0 {
		t.Fatalf("an idle 250ms tube received %d/50 interactive chunks", picks[slow])
	}

	if isStragglerRTT(250*time.Millisecond, 40*time.Millisecond) {
		t.Fatal("a 250ms tube next to a 40ms one must not become a straggler: bulk aggregation needs it")
	}
}

func TestStragglerStillLeavesRotationWithIdleEscape(t *testing.T) {
	s := newScheduler([]string{"raw_ws", "silo"}, []tubeLike{newFakeTube(), newFakeTube()})
	now := time.Now()
	fast, slow := s.list()[0], s.list()[1]
	for _, sf := range []*subflow{fast, slow} {
		sf.confirmed.Store(true)
	}
	for n := 0; n < 8; n++ {
		fast.metrics.recordRTT(now, 40*time.Millisecond)
		slow.metrics.recordRTT(now, 3*time.Second)
	}
	fast.metrics.recordDelivery(now, 12000, now.Add(-40*time.Millisecond), 0, time.Time{}, false)

	if !isStragglerRTT(3*time.Second, 40*time.Millisecond) {
		t.Fatal("3s next to 40ms must count as a straggler")
	}

	slowPicks := 0
	for i := 0; i < 200; i++ {
		fast.inflightBytes.Store(0)
		sf := s.pickDelayAware(1200, maxReorderChunks, true)
		if sf == slow {
			slowPicks++
		}
		fast.inflightBytes.Store(1024)
	}
	if slowPicks != 0 {
		t.Fatalf("the 3s straggler was picked %d/200 times for fresh data", slowPicks)
	}
}

func TestBondingAggregatesHeterogeneousThroughput(t *testing.T) {
	res := runHeterogeneousSim(t, 250*time.Millisecond, 2*time.Second, 3*time.Second)

	t.Logf("aggregated pool: goodput=%.2f/%.2f Mbps (%.1f%%), retransmit=%.2f%%, "+
		"tubes=[raw_ws=%dKB, livekit=%dKB, silo=%dKB]",
		res.goodputMbps, res.theoreticalMbps, res.efficiencyPct, res.retransmitPct,
		res.perTubeBytes[0]/1024, res.perTubeBytes[1]/1024, res.perTubeBytes[2]/1024)

	for i, name := range []string{"raw_ws", "livekit", "silo"} {
		if res.perTubeBytes[i] == 0 {
			t.Fatalf("subflow %s carried no bytes: bond is not aggregating", name)
		}
	}

	if res.perTubeBytes[1]*4 < res.perTubeBytes[0] {
		t.Fatalf("livekit carried %d KB vs raw_ws %d KB: a usable tube was starved",
			res.perTubeBytes[1]/1024, res.perTubeBytes[0]/1024)
	}
}

func TestDynamicWindowIgnoresIdleTubeRTT(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	bc := newBondConn(ctx, []string{"fast", "idle"}, []tubeLike{newFakeTube(), newFakeTube()},
		testLogger{}, defaultConnOptions())
	defer func() { _ = bc.Close() }()

	now := time.Now()
	subs := bc.sched.list()
	for _, sf := range subs {
		sf.confirmed.Store(true)
		sf.metrics.recordDelivery(now, 12000, now.Add(-40*time.Millisecond), 0, time.Time{}, false)
	}
	for n := 0; n < 8; n++ {
		subs[0].metrics.recordRTT(now, 40*time.Millisecond)
		subs[1].metrics.recordRTT(now, 3*time.Second)
	}

	subs[0].inflightBytes.Store(12000)

	_, rtt, measured := bc.sched.totalBandwidthAndActiveMaxRTT()
	if !measured {
		t.Fatal("pool was not measured")
	}
	if rtt > time.Second {
		t.Fatalf("idle tube RTT (%s) leaked into the window", rtt)
	}

	chunks, _ := bc.dynamicWindowLimits()
	if chunks > maxWindowChunks {
		t.Fatalf("window = %d chunks, above maxWindowChunks=%d", chunks, maxWindowChunks)
	}
	if chunks < minDynamicWindowChunks {
		t.Fatalf("window = %d chunks, below minDynamicWindowChunks=%d", chunks, minDynamicWindowChunks)
	}
}
