package stealth

import (
	"context"
	"math/rand/v2"
	"time"
)

type JitterSpec struct {
	Base   time.Duration
	Spread float64
	Min    time.Duration
	Max    time.Duration
}

func Jitter(spec JitterSpec) time.Duration {
	base := spec.Base
	if base < 0 {
		base = 0
	}
	spread := spec.Spread
	if spread < 0 {
		spread = 0
	}
	if spread > 1 {
		spread = 1
	}
	var delta time.Duration
	if spread > 0 && base > 0 {
		width := float64(base) * spread
		sample := (rand.Float64() + rand.Float64() + rand.Float64()) / 3
		delta = time.Duration((sample*2 - 1) * width)
	}
	value := base + delta
	if value < spec.Min {
		value = spec.Min
	}
	if spec.Max > 0 && value > spec.Max {
		value = spec.Max
	}
	if value < 0 {
		return 0
	}
	return value
}

func SleepCtx(ctx context.Context, duration time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if duration <= 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			return nil
		}
	}
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func RunJitterLoop(ctx context.Context, spec JitterSpec, fn func(context.Context) bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return
	}
	for {
		if !fn(ctx) {
			return
		}
		if err := SleepCtx(ctx, Jitter(spec)); err != nil {
			return
		}
	}
}

func RunJitterLoopDynamic(ctx context.Context, spec func() JitterSpec, fn func(context.Context) bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	if spec == nil || fn == nil {
		return
	}
	for {
		if !fn(ctx) {
			return
		}
		if err := SleepCtx(ctx, Jitter(spec())); err != nil {
			return
		}
	}
}

func RunJitterLoopWake(ctx context.Context, spec JitterSpec, wake <-chan struct{}, fn func(context.Context) bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return
	}
	for {
		if !fn(ctx) {
			return
		}
		timer := time.NewTimer(Jitter(spec))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-wake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
		}
	}
}

func RunJitterLoopWakeDynamicFn(ctx context.Context, spec func() JitterSpec, wake func() <-chan struct{}, fn func(context.Context) bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	if spec == nil || fn == nil {
		return
	}
	for {
		if !fn(ctx) {
			return
		}
		var wakeC <-chan struct{}
		if wake != nil {
			wakeC = wake()
		}
		timer := time.NewTimer(Jitter(spec()))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-wakeC:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
		}
	}
}

func RunJitterLoopWakeDynamic(ctx context.Context, spec func() JitterSpec, wake <-chan struct{}, fn func(context.Context) bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	if spec == nil || fn == nil {
		return
	}
	for {
		if !fn(ctx) {
			return
		}
		timer := time.NewTimer(Jitter(spec()))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-wake:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
		}
	}
}

type Backoff struct {
	Base        time.Duration
	Max         time.Duration
	JitterRatio float64

	current time.Duration
}

func (b *Backoff) Next() time.Duration {
	if b == nil {
		return 0
	}
	if b.Base <= 0 {
		b.Base = time.Second
	}
	if b.Max <= 0 || b.Max < b.Base {
		b.Max = b.Base
	}
	if b.current <= 0 {
		b.current = b.Base
	} else if b.current < b.Max {
		b.current *= 2
		if b.current > b.Max || b.current < 0 {
			b.current = b.Max
		}
	}
	ratio := b.JitterRatio
	if ratio < 0 {
		ratio = 0
	}
	if ratio > 1 {
		ratio = 1
	}
	return Jitter(JitterSpec{Base: b.current, Spread: ratio, Min: b.Base, Max: b.Max})
}

func (b *Backoff) Reset() {
	if b != nil {
		b.current = 0
	}
}
