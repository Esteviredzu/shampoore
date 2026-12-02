package stealth

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestJitterBoundsAndBackoff(t *testing.T) {
	spec := JitterSpec{Base: 100 * time.Millisecond, Spread: .25, Min: 80 * time.Millisecond, Max: 120 * time.Millisecond}
	for i := 0; i < 100; i++ {
		got := Jitter(spec)
		if got < spec.Min || got > spec.Max {
			t.Fatalf("jitter out of range: %s", got)
		}
	}
	b := Backoff{Base: 10 * time.Millisecond, Max: 40 * time.Millisecond}
	if got := b.Next(); got != 10*time.Millisecond {
		t.Fatalf("first backoff = %s", got)
	}
	if got := b.Next(); got != 20*time.Millisecond {
		t.Fatalf("second backoff = %s", got)
	}
	if got := b.Next(); got != 40*time.Millisecond {
		t.Fatalf("third backoff = %s", got)
	}
	b.Reset()
	if got := b.Next(); got != 10*time.Millisecond {
		t.Fatalf("reset backoff = %s", got)
	}
}

func TestSleepCtxAndJitterLoopStop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := SleepCtx(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("SleepCtx error = %v", err)
	}

	var calls atomic.Int32
	loopCtx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunJitterLoop(loopCtx, JitterSpec{Base: time.Millisecond, Spread: .2}, func(context.Context) bool {
			if calls.Add(1) == 2 {
				stop()
			}
			return true
		})
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("jitter loop did not stop")
	}
	if calls.Load() < 1 {
		t.Fatal("jitter loop did not invoke callback")
	}
}
