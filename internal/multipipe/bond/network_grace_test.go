package bond

import (
	"testing"
	"time"
)

func TestNetworkGraceStretchesSendBudget(t *testing.T) {
	bc := &BondConn{sendBudget: time.Second}
	if got := bc.effectiveSendBudget(); got != time.Second {
		t.Fatalf("send budget before a network change = %s, want 1s", got)
	}
	bc.noteNetworkChange()
	if got := bc.effectiveSendBudget(); got != networkChangeSendBudget {
		t.Fatalf("send budget inside the network grace = %s, want %s", got, networkChangeSendBudget)
	}

	bc.networkGraceUntil.Store(time.Now().Add(-time.Second).UnixNano())
	if got := bc.effectiveSendBudget(); got != time.Second {
		t.Fatalf("send budget after the grace = %s, want 1s", got)
	}
}
