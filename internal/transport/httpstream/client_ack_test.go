package httpstream

import "testing"

func TestNoteDownlinkProgressSelectsAckWakeByWatermark(t *testing.T) {
	c := &Client{
		ackWake:   make(chan struct{}, 1),
		ackUrgent: make(chan struct{}, 1),
	}

	c.noteDownlinkProgress(downlinkAckWatermark / 2)
	if got := c.downlinkAckBytes.Load(); got != downlinkAckWatermark/2 {
		t.Fatalf("pending downlink bytes = %d, want %d", got, downlinkAckWatermark/2)
	}
	select {
	case <-c.ackWake:
	default:
		t.Fatal("ordinary progress did not wake ack loop")
	}
	select {
	case <-c.ackUrgent:
		t.Fatal("ordinary progress triggered urgent ACK")
	default:
	}

	c.noteDownlinkProgress(downlinkAckWatermark / 2)
	if got := c.downlinkAckBytes.Load(); got != downlinkAckWatermark {
		t.Fatalf("pending downlink bytes = %d, want watermark %d", got, downlinkAckWatermark)
	}
	select {
	case <-c.ackUrgent:
	default:
		t.Fatal("watermark progress did not trigger urgent ACK")
	}
}
