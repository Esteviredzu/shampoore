package transport

import (
	"context"
	"sync"
	"time"
)

const (
	FastAttemptTimeout = 6 * time.Second

	FastRetryDelay = 300 * time.Millisecond

	FastAttempts = 2
)

func AttemptTimeout(attempt int, full time.Duration) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	if attempt >= FastAttempts {
		return full
	}
	if full > 0 && full < FastAttemptTimeout {
		return full
	}
	return FastAttemptTimeout
}

func FastRetry(attempt int) (time.Duration, bool) {
	if attempt < 0 {
		attempt = 0
	}
	if attempt >= FastAttempts {
		return 0, false
	}
	return FastRetryDelay, true
}

type PoolResetter interface {
	ResetPools()
}

func ResetPools(tr Transport) {
	if tr == nil {
		return
	}
	if r, ok := tr.(PoolResetter); ok {
		r.ResetPools()
	}
}

type attemptTracker struct {
	mu      sync.Mutex
	attempt int
}

func (a *attemptTracker) get() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.attempt
}

func (a *attemptTracker) fail() {
	a.mu.Lock()
	a.attempt++
	a.mu.Unlock()
}

func (a *attemptTracker) reset() {
	a.mu.Lock()
	a.attempt = 0
	a.mu.Unlock()
}

func sleepCtx(ctx context.Context, delay time.Duration) bool {
	if delay <= 0 {
		return ctx == nil || ctx.Err() == nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	if ctx == nil {
		<-timer.C
		return true
	}
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
