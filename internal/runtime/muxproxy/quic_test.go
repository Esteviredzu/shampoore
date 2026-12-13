package muxproxy

import (
	"net/netip"
	"testing"
)

func TestUDP443PassesWhenQuicAllowed(t *testing.T) {
	SetBlockQuic(false)
	t.Cleanup(func() { SetBlockQuic(false) })
	if quicBlocked() {
		t.Fatal("QUIC must be allowed by default")
	}
}

func TestQuicBlockIsExplicitOnly(t *testing.T) {
	SetBlockQuic(true)
	t.Cleanup(func() { SetBlockQuic(false) })
	if !quicBlocked() {
		t.Fatal("block_quic did not take effect")
	}
}

func TestNameLookupClearedWithMux(t *testing.T) {
	SetNameLookup(func(netip.Addr) (string, bool) { return "x", true })
	SetMux(nil, true)
	ClearIf(nil)
	_, _, _, names, _ := sniffSnapshot()
	if names != nil {
		t.Fatal("name lookup survived ClearIf")
	}
}
