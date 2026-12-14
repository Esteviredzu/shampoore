package bond

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/transport"
)

func TestMarkDeadDoesNotRecordLoss(t *testing.T) {
	s := newScheduler([]string{"a"}, []tubeLike{newFakeTube()})
	sf := s.subflows[0]

	for i := 0; i < 5; i++ {
		s.MarkDead(sf, transport.ErrPipeReset)
	}

	if got := sf.metrics.lossRate(); got != 0 {
		t.Fatalf("transport failure recorded lossRate=%.3f, want 0", got)
	}
	if !s.isDead(sf) {
		t.Fatal("MarkDead did not park the tube")
	}
	if got := sf.lastError(); got == "" {
		t.Fatal("MarkDead dropped the concrete error")
	}
}

func TestRecordLossStillCountsRealLoss(t *testing.T) {
	s := newScheduler([]string{"a"}, []tubeLike{newFakeTube()})
	sf := s.subflows[0]

	for i := 0; i < 6; i++ {
		s.RecordLoss(sf)
	}
	if got := sf.metrics.lossRate(); got <= stragglerLossLimit {
		t.Fatalf("lossRate = %.3f, want > %.2f after NACK evidence", got, stragglerLossLimit)
	}
}

func TestColdTubeIsNotDemotedByLoss(t *testing.T) {
	subs := []*subflow{{name: "cold", tube: newFakeTube()}}
	subs[0].metrics.recordLoss()
	subs[0].metrics.recordLoss()
	subs[0].metrics.recordLoss()

	s := &scheduler{subflows: subs}
	now := time.Now()
	if s.demoted(subs[0], subs, now, now.UnixNano()) {
		t.Fatal("a tube without any delivery was demoted by loss alone")
	}
}

func TestKeepaliveSendDoesNotConfirmATube(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cons := NewBondConn(ctx, []string{"0-silo"}, []tubeLike{&acceptingTube{}}, testLogger{})
	defer func() { _ = cons.Close() }()

	sf := cons.sched.list()[0]
	cons.sendKeepalive(sf, false)
	if sf.confirmed.Load() {
		t.Fatal("keepalive send confirmed a tube that never delivered anything")
	}
}

func TestFanOutStopsAfterTheFirstWarmTube(t *testing.T) {
	s := newScheduler([]string{"a", "b"}, []tubeLike{newFakeTube(), newFakeTube()})
	if s.anyWarm() {
		t.Fatal("a fresh pool already reports a warm tube")
	}
	s.noteSendSuccess(s.subflows[0])
	if !s.anyWarm() {
		t.Fatal("a tube that accepted a frame is not reported as warm")
	}
	if s.subflows[0].confirmed.Load() {
		t.Fatal("warm must not imply confirmed")
	}
}

func TestAnyWarmIgnoresDeadTubes(t *testing.T) {
	s := newScheduler([]string{"a"}, []tubeLike{newFakeTube()})
	sf := s.subflows[0]
	s.noteSendSuccess(sf)
	s.MarkDead(sf, errors.New("boom"))
	if s.anyWarm() {
		t.Fatal("a parked tube still counts as warm")
	}
}
