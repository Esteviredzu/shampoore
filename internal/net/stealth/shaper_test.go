package stealth

import "testing"

func TestPacketShaperPaddingAndSplitsAreBounded(t *testing.T) {
	shaper := NewPacketShaper(SizeProfile{
		MinBytes:        256,
		MaxBytes:        2048,
		SmallPadMax:     64,
		LargePadMax:     128,
		SplitMin:        900,
		SplitMax:        1200,
		TargetMeanBytes: 512,
	})
	for i := 0; i < 100; i++ {
		pad := shaper.PadLen(600)
		if pad < 0 || pad > 128 {
			t.Fatalf("pad length out of range: %d", pad)
		}
		limit := shaper.NextSplitLimit()
		if limit < 900 || limit > 1200 {
			t.Fatalf("split limit out of range: %d", limit)
		}
	}
	frame := []byte("payload")
	shaped := shaper.PadFrame(frame)
	if len(shaped) < 256 || len(shaped) > 320 {
		t.Fatalf("padded frame length = %d", len(shaped))
	}
}

func TestPacketShaperMaxBytesAndNil(t *testing.T) {
	shaper := NewPacketShaper(SizeProfile{MaxBytes: 100, SplitMin: 10, SplitMax: 10})
	if got := len(shaper.PadFrame(make([]byte, 100))); got != 100 {
		t.Fatalf("max-sized frame grew to %d", got)
	}
	if got := (*PacketShaper)(nil).PadLen(10); got != 0 {
		t.Fatalf("nil shaper pad = %d", got)
	}
}
