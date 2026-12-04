package bond

import (
	"context"
	"testing"
	"time"
)

func TestAgeHedgeDuplicatesAStuckChunk(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fast := newFakeTube()
	slow := newFakeTube()
	bc := newBondConn(ctx, []string{"fast", "slow"}, []tubeLike{fast, slow}, testLogger{}, defaultConnOptions())
	defer func() { _ = bc.Close() }()

	now := time.Now()
	subs := bc.sched.list()
	for i, sf := range subs {
		sf.confirmed.Store(true)
		rtt := 40 * time.Millisecond
		if i == 1 {
			rtt = 40 * time.Millisecond
		}
		for n := 0; n < 8; n++ {
			sf.metrics.recordRTT(now, rtt)
		}
	}

	bc.sentMu.Lock()
	bc.unacked[0] = &sentEntry{
		data:   []byte("0123456789abcdef"),
		size:   16,
		sf:     subs[1],
		sentAt: now.Add(-75 * time.Millisecond),
	}
	bc.sentAck = 0
	bc.highestSackedSeq = 0
	bc.sentMu.Unlock()

	before := bc.HedgeBytes()
	bc.checkSpeculativeTLP()

	if got := bc.HedgeBytes(); got <= before {
		t.Fatalf("hedgeBytes = %d, want an age-based hedge to be counted", got-before)
	}
	if got := bc.HedgeCount(); got == 0 {
		t.Fatal("hedgeCount = 0, want the age hedge recorded")
	}

	waitFor(t, 2*time.Second, "a duplicate chunk on another tube", func() bool {
		return dataFrameCount(fast.sentFrames())+dataFrameCount(slow.sentFrames()) >= 1
	})
}

func TestAgeHedgeDisabledOnLossyTube(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	fast := newFakeTube()
	lossy := newFakeTube()
	bc := newBondConn(ctx, []string{"fast", "lossy"}, []tubeLike{fast, lossy}, testLogger{}, defaultConnOptions())
	defer func() { _ = bc.Close() }()

	now := time.Now()
	subs := bc.sched.list()
	for _, sf := range subs {
		sf.confirmed.Store(true)
		for n := 0; n < 8; n++ {
			sf.metrics.recordRTT(now, 40*time.Millisecond)
		}
	}

	for i := 0; i < 8; i++ {
		subs[1].metrics.recordLoss()
	}
	if got := subs[1].metrics.lossRate(); got <= hedgeLossCeiling {
		t.Fatalf("lossRate = %.2f, want > %.2f", got, hedgeLossCeiling)
	}

	bc.sentMu.Lock()
	bc.unacked[0] = &sentEntry{
		data:   []byte("0123456789abcdef"),
		size:   16,
		sf:     subs[1],
		sentAt: now.Add(-75 * time.Millisecond),
	}
	bc.sentAck = 0
	bc.highestSackedSeq = 0
	bc.sentMu.Unlock()

	before := bc.HedgeCount()
	bc.checkSpeculativeTLP()
	if bc.HedgeCount() != before {
		t.Fatal("a lossy tube must not receive age-based hedges")
	}
}

func TestMetricsExposeLossAndPenalty(t *testing.T) {
	s := newScheduler([]string{"fast", "slow"}, []tubeLike{newFakeTube(), newFakeTube()})
	now := time.Now()
	subs := s.list()
	subs[0].confirmed.Store(true)
	subs[1].confirmed.Store(true)
	for n := 0; n < 8; n++ {
		subs[0].metrics.recordRTT(now, 40*time.Millisecond)
		subs[1].metrics.recordRTT(now, 400*time.Millisecond)
	}
	for i := 0; i < 4; i++ {
		subs[1].metrics.recordLoss()
	}

	snaps := s.Snapshot()
	if len(snaps) != 2 {
		t.Fatalf("snapshots = %d", len(snaps))
	}
	if snaps[0].StragglerPenalty != 0 {
		t.Fatalf("fastest tube penalty = %.2f, want 0", snaps[0].StragglerPenalty)
	}
	if snaps[1].StragglerPenalty <= 0 {
		t.Fatalf("slow tube penalty = %.2f, want > 0", snaps[1].StragglerPenalty)
	}
	if snaps[1].LossRate <= 0 {
		t.Fatalf("slow tube lossRate = %.2f, want > 0", snaps[1].LossRate)
	}
	if snaps[0].LossRate != 0 {
		t.Fatalf("clean tube lossRate = %.2f, want 0", snaps[0].LossRate)
	}
}
