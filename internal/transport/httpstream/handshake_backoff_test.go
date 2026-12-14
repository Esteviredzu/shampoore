package httpstream

import (
	"context"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

func TestHandshakeTimeoutDelayIsFastThenSlow(t *testing.T) {
	if handshakeTimeoutBase < 12*time.Second {
		t.Fatalf("handshakeTimeoutBase = %s, want >= 12s", handshakeTimeoutBase)
	}
	if handshakeTimeoutJitter > 3*time.Second {
		t.Fatalf("handshakeTimeoutJitter = %s, want <= 3s", handshakeTimeoutJitter)
	}
	if got := handshakeTimeoutDelay(1); got != handshakeFirstRetry {
		t.Fatalf("first handshake retry delay = %s, want %s", got, handshakeFirstRetry)
	}
	if handshakeFirstRetry > 3*time.Second {
		t.Fatalf("handshakeFirstRetry = %s, want <= 3s", handshakeFirstRetry)
	}
	for i := 0; i < 50; i++ {
		got := handshakeTimeoutDelay(2 + i%3)
		if got < handshakeTimeoutBase || got > handshakeTimeoutBase+handshakeTimeoutJitter {
			t.Fatalf("handshake delay = %s out of [%s, %s]",
				got, handshakeTimeoutBase, handshakeTimeoutBase+handshakeTimeoutJitter)
		}
	}
}

func TestWaitHandshakeRetryHonoursContext(t *testing.T) {
	c := &Client{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if c.waitHandshakeRetry(ctx, 1) {
		t.Fatal("waitHandshakeRetry returned true on a cancelled context")
	}
}

func TestHandshakeTimeoutClassification(t *testing.T) {
	if utlsdial.HandshakeTimeout(nil) {
		t.Fatal("nil error classified as a handshake timeout")
	}
}
