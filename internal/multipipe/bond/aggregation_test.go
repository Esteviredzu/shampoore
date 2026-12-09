package bond

import (
	"context"
	"math"
	"testing"
	"time"
)

func TestMixedFastAndSlowTubesAreAggregated(t *testing.T) {
	s := newScheduler([]string{"raw_ws", "jellyfin"}, []tubeLike{newFakeTube(), newFakeTube()})
	now := time.Now()

	fast, slow := s.list()[0], s.list()[1]
	for _, sf := range []*subflow{fast, slow} {
		sf.confirmed.Store(true)
	}
	for n := 0; n < 8; n++ {
		fast.metrics.recordRTT(now.Add(-time.Duration(n)*time.Second), 40*time.Millisecond)
		slow.metrics.recordRTT(now.Add(-time.Duration(n)*time.Second), 180*time.Millisecond)
	}

	if s.demoted(slow, s.list(), now, now.UnixNano()) {
		t.Fatal("a 180ms tube was demoted next to a 40ms tube; aggregation is broken")
	}
	if isStragglerRTT(180*time.Millisecond, 40*time.Millisecond) {
		t.Fatal("isStragglerRTT demoted a 180ms tube next to a 40ms tube")
	}

	picked := map[string]int{}
	const rounds = 400
	for i := 0; i < rounds; i++ {
		sf := s.pickDelayAware(1200, maxReorderChunks, true)
		if sf == nil {
			t.Fatalf("pick %d returned nil on a healthy two-tube pool", i)
		}
		picked[sf.name]++

		sf.queuedBytes.Add(1200)
		if i%4 == 3 {
			for _, tube := range s.list() {
				if q := tube.queuedBytes.Load(); q >= 1200 {
					tube.queuedBytes.Add(-1200)
				}
			}
		}
	}

	if picked["raw_ws"] < rounds/10 {
		t.Fatalf("fast tube picked %d/%d times", picked["raw_ws"], rounds)
	}
	if picked["jellyfin"] < rounds/10 {
		t.Fatalf("slow tube picked %d/%d times: bond is not aggregating", picked["jellyfin"], rounds)
	}
}

func TestStragglerThresholdKeepsUsableTubes(t *testing.T) {
	cases := []struct {
		name    string
		srtt    time.Duration
		fast    time.Duration
		wantOut bool
	}{
		{"40ms next to 40ms", 40 * time.Millisecond, 40 * time.Millisecond, false},
		{"120ms next to 40ms", 120 * time.Millisecond, 40 * time.Millisecond, false},
		{"180ms next to 40ms", 180 * time.Millisecond, 40 * time.Millisecond, false},
		{"200ms next to 40ms", 200 * time.Millisecond, 40 * time.Millisecond, false},
		{"600ms next to 40ms", 600 * time.Millisecond, 40 * time.Millisecond, true},
		{"2s next to 40ms", 2 * time.Second, 40 * time.Millisecond, true},
	}
	for _, tc := range cases {
		if got := isStragglerRTT(tc.srtt, tc.fast); got != tc.wantOut {
			t.Fatalf("%s: isStragglerRTT = %v, want %v", tc.name, got, tc.wantOut)
		}
	}
}

func TestDynamicWindowScalesWithLiveTubes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	single := newBondConn(ctx, []string{"a"}, []tubeLike{newFakeTube()}, testLogger{}, defaultConnOptions())
	defer func() { _ = single.Close() }()
	mixedCtx, mixedCancel := context.WithCancel(context.Background())
	defer mixedCancel()
	mixed := newBondConn(mixedCtx, []string{"a", "b", "c"}, []tubeLike{newFakeTube(), newFakeTube(), newFakeTube()}, testLogger{}, defaultConnOptions())
	defer func() { _ = mixed.Close() }()

	now := time.Now()
	for _, bc := range []*BondConn{single, mixed} {
		for _, sf := range bc.sched.list() {
			sf.confirmed.Store(true)
			for n := 0; n < 8; n++ {
				sf.metrics.recordRTT(now, 40*time.Millisecond)
			}
			sf.metrics.recordDelivery(now, 12000, now.Add(-40*time.Millisecond), 0, time.Time{}, false)
			sf.inflightBytes.Store(1024)
		}
	}

	singleChunks, _ := single.dynamicWindowLimits()
	mixedChunks, _ := mixed.dynamicWindowLimits()
	if mixedChunks <= singleChunks {
		t.Fatalf("window with 3 tubes = %d chunks, single tube = %d: window does not scale",
			mixedChunks, singleChunks)
	}

	wantFloor := minDynamicWindowChunks * len(mixed.sched.list())
	if wantFloor > maxReorderChunks {
		wantFloor = maxReorderChunks
	}
	if mixedChunks < wantFloor {
		t.Fatalf("window with 3 tubes = %d chunks, want >= %d", mixedChunks, wantFloor)
	}
}

func TestLivenessKeepsTubeThatIsDeliveringData(t *testing.T) {
	s := &scheduler{}
	sf := &subflow{}
	now := time.Now()
	s.NoteProbeSent(sf, now.Add(-2*time.Second))
	if !s.LivenessExpired(sf, time.Second) {
		t.Fatal("an unanswered probe must expire when the tube is silent")
	}
	s.NoteRecv(sf, now.Add(-10*time.Millisecond))
	if s.LivenessExpired(sf, time.Second) {
		t.Fatal("a tube that delivered a frame 10ms ago was reported dead")
	}
	if !s.hasRecentInbound(sf, time.Second) {
		t.Fatal("hasRecentInbound missed a fresh inbound frame")
	}
}

func TestLossEWMADecaysOnceInsteadOfCompounding(t *testing.T) {
	m := &tubeMetrics{}
	for i := 0; i < 24; i++ {
		m.recordLoss()
	}
	if got := m.lossRate(); got <= stragglerLossLimit {
		t.Fatalf("lossRate = %.3f, want > %.2f", got, stragglerLossLimit)
	}

	m.mu.Lock()
	m.lossLastAt = time.Now().Add(-lossDecayAfter - 6*lossDecayHalfLife)
	m.mu.Unlock()

	first := m.lossRate()
	second := m.lossRate()
	if second > first+0.001 {
		t.Fatalf("lossRate grew between reads: %.4f -> %.4f", first, second)
	}
	if math.Abs(second-first) > 0.5 && first != 0 && second != 0 {
		t.Fatalf("lossRate compounded between reads: %.4f -> %.4f", first, second)
	}
	if second >= stragglerLossLimit {
		t.Fatalf("lossRate = %.4f after six half-lives of quiet, want it below the demotion threshold", second)
	}
}
