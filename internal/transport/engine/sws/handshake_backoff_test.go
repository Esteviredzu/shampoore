package sws

import (
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/transport/netpolicy"
)

func TestHandshakeTimeoutBackoffIsFastThenSlow(t *testing.T) {
	if got, want := netpolicy.HandshakeBackoff(1), netpolicy.HandshakeFirstRetry; got != want {
		t.Fatalf("first handshake retry delay = %s, want %s", got, want)
	}
	for i := 0; i < 50; i++ {
		got := netpolicy.HandshakeBackoff(2 + i%3)
		if got < netpolicy.HandshakeTimeoutBase {
			t.Fatalf("handshake delay = %s, want >= %s", got, netpolicy.HandshakeTimeoutBase)
		}
		if got > netpolicy.HandshakeTimeoutBase+netpolicy.HandshakeTimeoutJitter {
			t.Fatalf("handshake delay = %s, want <= %s",
				got, netpolicy.HandshakeTimeoutBase+netpolicy.HandshakeTimeoutJitter)
		}
	}

	base := defaultReconnectDelay
	if base > 2*time.Second {
		t.Fatalf("default reconnect delay = %s, want a fast reconnect", base)
	}
	if next := nextBackoffDelay(base); next >= netpolicy.HandshakeTimeoutBase {
		t.Fatalf("normal reconnect delay = %s is not faster than the handshake backoff", next)
	}
}
