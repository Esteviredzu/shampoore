package flowmux

import (
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/transport"
)

func TestLatencyFilterIsRelativeToTheBestTube(t *testing.T) {
	m := testFlowMux(t,
		[]transport.Transport{fakeTransport{}, fakeTransport{}, fakeTransport{}}, []string{"a", "b", "c"})
	setRTT := func(name string, rtt time.Duration) *subflow {
		for _, sf := range m.subflows {
			if sf.name == name {
				sf.healthMu.Lock()
				sf.medianRTT = rtt
				sf.healthMu.Unlock()
				return sf
			}
		}
		t.Fatalf("missing subflow %s", name)
		return nil
	}
	setRTT("a", 300*time.Millisecond)
	setRTT("b", 400*time.Millisecond)
	straggler := setRTT("c", 5*time.Second)

	got := m.latencyAwareCandidates(m.candidates(time.Now().UnixNano()))
	for _, sf := range got {
		if sf == straggler {
			t.Fatal("the 5 s tube survived filtering next to 300-400 ms siblings")
		}
	}
	if len(got) != 2 {
		t.Fatalf("kept %d candidates, want 2", len(got))
	}
}

func TestLatencyFilterKeepsLowLatencyPoolIntact(t *testing.T) {
	m := testFlowMux(t, []transport.Transport{fakeTransport{}, fakeTransport{}}, []string{"a", "b"})
	times := []time.Duration{time.Millisecond, 4 * time.Millisecond}
	for i, sf := range m.subflows {
		sf.healthMu.Lock()
		sf.medianRTT = times[i]
		sf.healthMu.Unlock()
	}
	if got := m.latencyAwareCandidates(m.subflows); len(got) != 2 {
		t.Fatalf("filtered a healthy low-latency pool down to %d tubes", len(got))
	}
}

func TestLossyTubeIsFilteredOut(t *testing.T) {
	m := testFlowMux(t, []transport.Transport{fakeTransport{}, fakeTransport{}}, []string{"clean", "lossy"})
	for _, sf := range m.subflows {
		sf.healthMu.Lock()
		sf.medianRTT = 50 * time.Millisecond
		sf.healthMu.Unlock()
	}
	lossy := m.subflows[1]
	lossy.healthMu.Lock()
	lossy.errorRate = lossyErrorRate + 1
	lossy.healthMu.Unlock()

	got := m.latencyAwareCandidates(m.candidates(time.Now().UnixNano()))
	for _, sf := range got {
		if sf == lossy {
			t.Fatal("a tube above the loss threshold stayed in rotation")
		}
	}
}

func TestBalancedScoringPenalisesLatency(t *testing.T) {
	m := testFlowMux(t, []transport.Transport{fakeTransport{}, fakeTransport{}}, []string{"fast", "slow"})
	setTubeHealth(m.subflows[0], 4_000_000, 40*time.Millisecond)
	setTubeHealth(m.subflows[1], 4_000_000, 600*time.Millisecond)
	primeMux(m)
	resetLoad(m)

	fast := m.subflows[0].compositeScore(1)
	slow := m.subflows[1].compositeScore(1)
	if fast <= slow*4 {
		t.Fatalf("composite scores: fast=%.0f slow=%.0f; latency is not penalised", fast, slow)
	}

	resetLoad(m)
	sf := m.pickBalanced([]*subflow{m.subflows[0], m.subflows[1]}, 1)
	if sf != m.subflows[0] {
		t.Fatalf("first pick went to %s despite the 15x score deficit", sf.name)
	}
}

func TestWatchSubflowsRemovesDeadTube(t *testing.T) {
	m := testFlowMux(t, []transport.Transport{fakeTransport{}, fakeTransport{}}, []string{"a", "b"})
	if len(m.subflowList()) != 2 {
		t.Fatalf("initial pool = %d", len(m.subflowList()))
	}
	if !m.removeSubflow(m.subflows[0]) {
		t.Fatal("removeSubflow reported no removal")
	}
	if got := len(m.subflowList()); got != 1 {
		t.Fatalf("pool after removal = %d, want 1", got)
	}
	if m.subflows[0].name != "b" {
		t.Fatalf("wrong tube survived removal: %s", m.subflows[0].name)
	}
	if m.removeSubflow(nil) {
		t.Fatal("removeSubflow(nil) must be a no-op")
	}
}

func TestLatencyFilterKeepsA180msTubeNextToA40msTube(t *testing.T) {
	m := testFlowMux(t,
		[]transport.Transport{fakeTransport{}, fakeTransport{}}, []string{"raw_ws", "jellyfin"})
	for i, sf := range m.subflows {
		sf.healthMu.Lock()
		sf.medianRTT = []time.Duration{40 * time.Millisecond, 180 * time.Millisecond}[i]
		sf.healthMu.Unlock()
	}
	got := m.latencyAwareCandidates(m.subflows)
	if len(got) != 2 {
		t.Fatalf("kept %d/2 candidates: a 180ms tube was filtered next to a 40ms tube", len(got))
	}
}
