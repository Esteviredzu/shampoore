package bond

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type blackholeTube struct {
	sent    atomic.Int64
	maxSize int
}

func newBlackholeTube() *blackholeTube { return &blackholeTube{maxSize: 12000} }

func (b *blackholeTube) Send(ctx context.Context, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	b.sent.Add(int64(len(data)))
	return nil
}

func (b *blackholeTube) Receive(ctx context.Context) ([]byte, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (b *blackholeTube) MaxMessageSize() int { return b.maxSize }

func TestBlackholeTubeIsParkedFromData(t *testing.T) {
	prev := probeTimeoutOverride
	probeTimeoutOverride = 300 * time.Millisecond
	prevTick := livenessCheckInterval
	livenessCheckInterval = 50 * time.Millisecond
	t.Cleanup(func() {
		probeTimeoutOverride = prev
		livenessCheckInterval = prevTick
	})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	hole := newBlackholeTube()
	fastA, _ := newMemPair()
	sender := NewBondConn(ctx, []string{"hole", "fast"}, []tubeLike{hole, fastA}, testLogger{})
	defer func() { _ = sender.Close() }()

	sched := sender.sched
	var sf *subflow
	for _, cand := range sched.list() {
		if cand.name == "hole" {
			sf = cand
		}
	}
	if sf == nil {
		t.Fatal("hole subflow not registered")
	}

	sched.NoteProbeSent(sf, time.Now())

	waitFor(t, 6*time.Second, "blackhole tube to be parked", func() bool {
		return sched.isDead(sf)
	})

	for i := 0; i < 20; i++ {
		before := hole.sent.Load()
		if _, err := sender.Write([]byte("payload")); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
		time.Sleep(2 * time.Millisecond)
		if hole.sent.Load() != before {
			t.Fatalf("write %d: the black-holed tube absorbed new data", i)
		}
	}
}

func TestLivenessExpiredSemantics(t *testing.T) {
	s := &scheduler{}
	sf := &subflow{}
	now := time.Now()
	if s.LivenessExpired(sf, time.Second) {
		t.Fatal("a never-probed tube must not be reported dead")
	}
	s.NoteProbeSent(sf, now.Add(-2*time.Second))
	if !s.LivenessExpired(sf, time.Second) {
		t.Fatal("an unanswered probe older than the timeout must expire")
	}
	s.NotePong(sf, now)
	if s.LivenessExpired(sf, time.Second) {
		t.Fatal("a pong newer than the probe must keep the tube alive")
	}

	s.NoteProbeSent(sf, now.Add(-500*time.Millisecond))
	s.NotePong(sf, now.Add(-1500*time.Millisecond))
	if !s.LivenessExpired(sf, 100*time.Millisecond) {
		t.Fatal("a stale pong must not clear an unanswered probe")
	}
}

var _ = errors.Is
