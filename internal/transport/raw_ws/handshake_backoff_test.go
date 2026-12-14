package raw_ws

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestHandshakeTimeoutBackoffIsFastThenSlow(t *testing.T) {
	if got := handshakeTimeoutDelay(1); got != handshakeFirstRetry {
		t.Fatalf("first handshake retry delay = %s, want %s", got, handshakeFirstRetry)
	}
	if handshakeFirstRetry > 3*time.Second {
		t.Fatalf("handshakeFirstRetry = %s, want <= 3s", handshakeFirstRetry)
	}
	for i := 0; i < 50; i++ {
		got := handshakeTimeoutDelay(2 + i%3)
		if got < handshakeTimeoutBase {
			t.Fatalf("handshake delay = %s, want >= %s", got, handshakeTimeoutBase)
		}
		if got > handshakeTimeoutBase+handshakeTimeoutJitter {
			t.Fatalf("handshake delay = %s, want <= %s", got, handshakeTimeoutBase+handshakeTimeoutJitter)
		}
	}
	if handshakeTimeoutBase < 12*time.Second {
		t.Fatalf("handshakeTimeoutBase = %s, want >= 12s", handshakeTimeoutBase)
	}
	if handshakeTimeoutJitter > 3*time.Second {
		t.Fatalf("handshakeTimeoutJitter = %s, want <= 3s", handshakeTimeoutJitter)
	}

	base := defaultReconnectDelay
	if base > 2*time.Second {
		t.Fatalf("default reconnect delay = %s, want a fast reconnect", base)
	}
	fast := nextBackoffDelay(base)
	if fast >= handshakeTimeoutBase {
		t.Fatalf("normal reconnect delay = %s is not faster than the handshake backoff", fast)
	}
	_ = context.Background()
	_ = errors.New
}
