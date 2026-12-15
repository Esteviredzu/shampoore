package retry

import (
	"context"
	"math/rand/v2"
	"strings"
	"sync"
	"time"
)

var (
	SlotStep = 250 * time.Millisecond

	SlotJitterMin = 0 * time.Millisecond
	SlotJitterMax = 500 * time.Millisecond

	BaseBackoff = 500 * time.Millisecond
	MaxBackoff  = 10 * time.Second

	BackoffJitterFrac = 0.5

	StableAfter = 60 * time.Second

	HoldLimit = 90 * time.Second

	holdCheckInterval = time.Second
)

type Entry struct {
	Key       string    `json:"key"`
	Failures  int       `json:"failures"`
	NextAt    time.Time `json:"next_at,omitempty"`
	LastError string    `json:"last_error,omitempty"`
	LastOK    time.Time `json:"last_ok,omitempty"`
}

type keyState struct {
	failures  int
	nextAt    time.Time
	lastErr   string
	lastOK    time.Time
	succeeded bool
}

type waiter struct {
	key string
}

type Gate struct {
	mu sync.Mutex

	engaged bool

	busy       bool
	grantAt    time.Time
	grantGen   uint64
	nextSlotAt time.Time

	waiters []*waiter
	keys    map[string]*keyState

	wake chan struct{}
}

func New() *Gate {
	return &Gate{
		keys: make(map[string]*keyState),
		wake: make(chan struct{}),
	}
}

func (g *Gate) Engage() {
	if g == nil {
		return
	}
	g.mu.Lock()
	if g.engaged {
		g.mu.Unlock()
		return
	}
	g.engaged = true
	g.mu.Unlock()
	g.notify()
}

func (g *Gate) Disengage() {
	if g == nil {
		return
	}
	g.mu.Lock()
	was := g.engaged
	g.engaged = false
	g.busy = false
	g.grantGen++
	g.waiters = nil
	g.keys = make(map[string]*keyState)
	g.nextSlotAt = time.Time{}
	g.mu.Unlock()
	if was {
		g.notify()
	}
}

func (g *Gate) Engaged() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.engaged
}

func (g *Gate) Poke() {
	if g == nil {
		return
	}
	g.mu.Lock()
	if !g.engaged {
		g.mu.Unlock()
		return
	}
	for _, st := range g.keys {
		st.failures = 0
		st.nextAt = time.Time{}
	}
	g.nextSlotAt = time.Now().Add(slotDelay())
	g.mu.Unlock()
	g.notify()
}

func (g *Gate) Stable(key string) {
	if g == nil {
		return
	}
	key = normalizeKey(key)
	g.mu.Lock()
	st := g.keys[key]
	if st != nil {
		if st.lastOK.IsZero() || time.Since(st.lastOK) >= StableAfter {
			st.failures = 0
			st.nextAt = time.Time{}
			st.lastErr = ""
		}
	}
	g.mu.Unlock()
}

func (g *Gate) Acquire(ctx context.Context, key string) (func(error), time.Duration, error) {
	if g == nil {
		return func(error) {}, 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	key = normalizeKey(key)
	start := time.Now()

	g.mu.Lock()
	if !g.engaged {
		g.mu.Unlock()

		var once sync.Once
		done := func(err error) {
			once.Do(func() { g.noteOutcome(key, err) })
		}
		return done, 0, nil
	}
	w := &waiter{key: key}
	g.waiters = append(g.waiters, w)

	for {

		now := time.Now()
		if !g.engaged {
			g.removeLocked(w)
			g.mu.Unlock()
			g.notify()

			var once sync.Once
			done := func(err error) {
				once.Do(func() { g.noteOutcome(key, err) })
			}
			return done, time.Since(start), nil
		}
		if g.holdExpiredLocked(now) {
			g.forceReleaseLocked()
		}
		if g.grantableLocked(w, now) {
			g.busy = true
			g.grantAt = now
			g.grantGen++
			gen := g.grantGen
			g.removeLocked(w)
			g.mu.Unlock()
			g.notify()

			var once sync.Once
			done := func(err error) {
				once.Do(func() { g.finish(key, gen, err) })
			}
			return done, time.Since(start), nil
		}

		wait := g.waitLocked(w.key, now)
		wake := g.wake
		g.mu.Unlock()

		var timer *time.Timer
		var timerC <-chan time.Time
		if wait > 0 {
			timer = time.NewTimer(wait)
			timerC = timer.C
		}
		select {
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			g.mu.Lock()
			g.removeLocked(w)
			g.mu.Unlock()
			g.notify()
			return nil, time.Since(start), ctx.Err()
		case <-wake:
			if timer != nil {
				timer.Stop()
			}
		case <-timerC:
		}
		g.mu.Lock()
	}
}

func (g *Gate) Snapshot() []Entry {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]Entry, 0, len(g.keys))
	for key, st := range g.keys {
		out = append(out, Entry{
			Key:       key,
			Failures:  st.failures,
			NextAt:    st.nextAt,
			LastError: st.lastErr,
			LastOK:    st.lastOK,
		})
	}
	return out
}

func (g *Gate) finish(key string, gen uint64, err error) {
	if g == nil {
		return
	}
	now := time.Now()
	g.mu.Lock()
	if gen != g.grantGen {

		g.mu.Unlock()
		return
	}
	g.busy = false
	g.nextSlotAt = now.Add(slotDelay())
	g.recordLocked(key, now, err)
	g.mu.Unlock()
	g.notify()
}

func (g *Gate) noteOutcome(key string, err error) {
	if g == nil {
		return
	}
	now := time.Now()
	g.mu.Lock()
	g.recordLocked(key, now, err)
	g.mu.Unlock()
	g.notify()
}

func (g *Gate) recordLocked(key string, now time.Time, err error) {
	st := g.keys[key]
	if st == nil {
		st = &keyState{}
		g.keys[key] = st
	}
	if err != nil {
		st.failures++
		st.lastErr = err.Error()
		st.nextAt = now.Add(backoffFor(st.failures))

		g.engaged = true
		return
	}
	st.failures = 0
	st.nextAt = time.Time{}
	st.lastErr = ""
	st.lastOK = now
	st.succeeded = true
}

func (g *Gate) grantableLocked(w *waiter, now time.Time) bool {
	if g.busy || len(g.waiters) == 0 || g.waiters[0] != w {
		return false
	}
	if now.Before(g.nextSlotAt) {
		return false
	}
	if st := g.keys[w.key]; st != nil && now.Before(st.nextAt) {
		return false
	}
	return true
}

func (g *Gate) waitLocked(key string, now time.Time) time.Duration {
	next := g.nextSlotAt
	if st := g.keys[key]; st != nil && st.nextAt.After(next) {
		next = st.nextAt
	}
	wait := next.Sub(now)
	if g.busy {

		if hold := g.grantAt.Add(HoldLimit); !hold.After(now) {
			return 0
		} else if slice := hold.Sub(now); slice < holdCheckInterval && slice < wait {
			wait = slice
		} else if wait > holdCheckInterval || wait <= 0 {
			wait = holdCheckInterval
		}
	}
	if wait <= 0 {
		wait = time.Millisecond
	}
	return wait
}

func (g *Gate) holdExpiredLocked(now time.Time) bool {
	if !g.busy || HoldLimit <= 0 {
		return false
	}
	return !g.grantAt.IsZero() && now.Sub(g.grantAt) >= HoldLimit
}

func (g *Gate) forceReleaseLocked() {
	g.busy = false
	g.grantGen++
	g.nextSlotAt = time.Time{}
}

func (g *Gate) removeLocked(w *waiter) {
	for i, cand := range g.waiters {
		if cand != w {
			continue
		}
		g.waiters = append(g.waiters[:i], g.waiters[i+1:]...)
		return
	}
}

func (g *Gate) notify() {
	if g == nil {
		return
	}
	g.mu.Lock()
	if g.wake != nil {
		close(g.wake)
	}
	g.wake = make(chan struct{})
	g.mu.Unlock()
}

func slotDelay() time.Duration {
	jitter := SlotJitterMin
	if SlotJitterMax > SlotJitterMin {
		jitter += time.Duration(rand.Int64N(int64(SlotJitterMax - SlotJitterMin)))
	}
	delay := SlotStep + jitter
	if delay < 0 {
		delay = 0
	}
	return delay
}

func backoffFor(failures int) time.Duration {
	if failures <= 0 {
		return 0
	}
	delay := BaseBackoff
	for i := 1; i < failures; i++ {
		delay *= 2
		if MaxBackoff > 0 && delay >= MaxBackoff {
			delay = MaxBackoff
			break
		}
	}
	if MaxBackoff > 0 && delay > MaxBackoff {
		delay = MaxBackoff
	}
	if BackoffJitterFrac > 0 && delay > 0 {
		delay += time.Duration(float64(delay) * BackoffJitterFrac * rand.Float64())
	}
	return delay
}

func normalizeKey(key string) string {
	key = strings.TrimSpace(key)
	if key == "" {
		return "default"
	}
	return key
}
