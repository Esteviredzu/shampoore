package tunnel

import (
	"encoding/binary"
	"testing"
)

func TestFrameDecoderRejectsOversizedPayload(t *testing.T) {
	hdr := make([]byte, FrameHeaderSize)
	copy(hdr[frameOffMagic:frameOffMagic+4], frameMagic[:])
	hdr[frameOffVersion] = frameVersion
	hdr[frameOffType] = frameTypeData
	binary.BigEndian.PutUint32(hdr[frameOffLength:frameOffLength+4], maxFramePayload+1)

	if _, err := NewFrameDecoder().Feed(hdr); err == nil {
		t.Fatal("decoder accepted a frame with an oversized payload")
	}
}

func TestEncodeFrameRejectsOversizedPayload(t *testing.T) {
	frame := &TunnelFrame{Type: FrameData, Data: make([]byte, maxFramePayload+1)}
	if _, err := EncodeFrame(frame); err == nil {
		t.Fatal("encoder accepted an oversized payload")
	}
}
