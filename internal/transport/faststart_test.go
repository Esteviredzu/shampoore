package transport

import (
	"context"
	"testing"
	"time"
)

func TestAttemptTimeoutUsesFastBudgetForFirstAttempts(t *testing.T) {
	full := 25 * time.Second
	for attempt := 0; attempt < FastAttempts; attempt++ {
		if got := AttemptTimeout(attempt, full); got != FastAttemptTimeout {
			t.Fatalf("AttemptTimeout(%d) = %s, want %s", attempt, got, FastAttemptTimeout)
		}
	}
	if got := AttemptTimeout(FastAttempts, full); got != full {
		t.Fatalf("AttemptTimeout(%d) = %s, want the full budget %s", FastAttempts, got, full)
	}
	if FastAttemptTimeout > 7*time.Second {
		t.Fatalf("FastAttemptTimeout = %s, want <= 7s", FastAttemptTimeout)
	}
}

func TestAttemptTimeoutNeverExceedsTheFullBudget(t *testing.T) {
	short := 2 * time.Second
	if got := AttemptTimeout(0, short); got != short {
		t.Fatalf("AttemptTimeout(0, %s) = %s, want %s", short, got, short)
	}
	if got := AttemptTimeout(0, 0); got != FastAttemptTimeout {
		t.Fatalf("AttemptTimeout(0, 0) = %s, want %s", got, FastAttemptTimeout)
	}
}

func TestFastRetryOnlyForTheFirstAttempts(t *testing.T) {
	for attempt := 0; attempt < FastAttempts; attempt++ {
		delay, ok := FastRetry(attempt)
		if !ok || delay != FastRetryDelay {
			t.Fatalf("FastRetry(%d) = %s/%v, want %s/true", attempt, delay, ok, FastRetryDelay)
		}
	}
	if _, ok := FastRetry(FastAttempts); ok {
		t.Fatalf("FastRetry(%d) still uses the fast path", FastAttempts)
	}
	if FastRetryDelay > 500*time.Millisecond {
		t.Fatalf("FastRetryDelay = %s, want <= 500ms", FastRetryDelay)
	}
}

type poolSpy struct {
	resets int
}

func (p *poolSpy) Start(context.Context) error { return nil }
func (p *poolSpy) Stop(context.Context) error  { return nil }
func (p *poolSpy) Send(context.Context, []byte) error {
	return nil
}
func (p *poolSpy) Receive(context.Context) ([]byte, error) { return nil, nil }
func (p *poolSpy) MaxMessageSize() int                     { return 1024 }
func (p *poolSpy) BytesDelivered() int64                   { return 0 }
func (p *poolSpy) BytesAcked() int64                       { return 0 }
func (p *poolSpy) ResetPools()                             { p.resets++ }

func TestResetPoolsReachesTheTransport(t *testing.T) {
	spy := &poolSpy{}
	ResetPools(NewAsyncStart(spy))
	ResetPools(NewRateLimited(spy, 0))
	if spy.resets != 2 {
		t.Fatalf("ResetPools reached the transport %d times, want 2", spy.resets)
	}

	ResetPools(nil)
	ResetPools(&poolSpy{})
}

func TestAttemptTrackerResetsAfterSuccess(t *testing.T) {
	var tr attemptTracker
	tr.fail()
	tr.fail()
	if got := tr.get(); got != 2 {
		t.Fatalf("attempt = %d, want 2", got)
	}
	tr.reset()
	if got := tr.get(); got != 0 {
		t.Fatalf("attempt after reset = %d, want 0", got)
	}
}

func TestSleepCtxHonoursCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if sleepCtx(ctx, time.Hour) {
		t.Fatal("sleepCtx reported success on a cancelled context")
	}
	if !sleepCtx(context.Background(), 0) {
		t.Fatal("sleepCtx with a zero delay should return immediately")
	}
}
