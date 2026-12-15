package livekit

import (
	"testing"
	"time"
)

func TestNextPublishRetryDelayGrowsAndCaps(t *testing.T) {
	prev := publishRetryMaxBackoff
	publishRetryMaxBackoff = 4 * time.Second
	t.Cleanup(func() { publishRetryMaxBackoff = prev })

	tests := []struct {
		current, want time.Duration
	}{
		{0, 500 * time.Millisecond},
		{250 * time.Millisecond, 500 * time.Millisecond},
		{time.Second, 2 * time.Second},
		{2 * time.Second, 4 * time.Second},
		{4 * time.Second, 4 * time.Second},
		{10 * time.Second, 4 * time.Second},
	}
	for _, tc := range tests {
		if got := nextPublishRetryDelay(tc.current); got != tc.want {
			t.Fatalf("nextPublishRetryDelay(%s) = %s, want %s", tc.current, got, tc.want)
		}
	}
}

func TestPublishRetryDelayAddsBoundedJitter(t *testing.T) {
	prevFrac := publishRetryJitterFrac
	publishRetryJitterFrac = 0.5
	t.Cleanup(func() { publishRetryJitterFrac = prevFrac })

	base := 200 * time.Millisecond
	for i := 0; i < 200; i++ {
		got := publishRetryDelay(base)
		if got < base {
			t.Fatalf("jitter shrank the delay: %s < %s", got, base)
		}
		if got > base+base/2+time.Millisecond {
			t.Fatalf("jitter exceeded the configured fraction: %s", got)
		}
	}

	publishRetryJitterFrac = 0
	if got := publishRetryDelay(base); got != base {
		t.Fatalf("zero jitter changed the delay: %s, want %s", got, base)
	}
}
