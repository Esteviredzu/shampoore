package stagger

import (
	"math/rand/v2"
	"time"
)

var (
	Step      = 1500 * time.Millisecond
	JitterMin = 500 * time.Millisecond
	JitterMax = 2000 * time.Millisecond
)

func Interval() time.Duration {
	if JitterMax <= JitterMin {
		return Step + JitterMin
	}
	jitter := JitterMin + time.Duration(rand.Int64N(int64(JitterMax-JitterMin)))
	return Step + jitter
}

func Schedule(n int) (order []int, delays []time.Duration) {
	if n <= 0 {
		return nil, nil
	}
	order = rand.Perm(n)
	delays = make([]time.Duration, n)
	for i := 1; i < n; i++ {
		delays[i] = delays[i-1] + Interval()
	}
	return order, delays
}
