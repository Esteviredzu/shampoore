package httpstream

import (
	"context"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
	"github.com/Esteviredzu/shampoore/internal/transport/netpolicy"
)

func TestHandshakeTimeoutDelayIsFastThenSlow(t *testing.T) {
	if got, want := netpolicy.HandshakeBackoff(1), netpolicy.HandshakeFirstRetry; got != want {
		t.Fatalf("first handshake retry delay = %s, want %s", got, want)
	}
	for i := 0; i < 50; i++ {
		got := netpolicy.HandshakeBackoff(2 + i%3)
		if got < netpolicy.HandshakeTimeoutBase ||
			got > netpolicy.HandshakeTimeoutBase+netpolicy.HandshakeTimeoutJitter {
			t.Fatalf("handshake delay = %s out of [%s, %s]",
				got, netpolicy.HandshakeTimeoutBase, netpolicy.HandshakeTimeoutBase+netpolicy.HandshakeTimeoutJitter)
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
