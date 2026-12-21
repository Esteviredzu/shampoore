package tunnel

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"
)

func countClientHellos(tr *fakeTransport, t *testing.T) int {
	t.Helper()
	n := 0
	for _, f := range tr.sentFrames(t) {
		if f.Type == FrameHello {
			n++
		}
	}
	return n
}

func TestHelloRetryOpensGateAfterFlushFailure(t *testing.T) {
	tr := newFakeTransport()
	var failing atomic.Bool
	failing.Store(true)
	tr.setSendFunc(func(ctx context.Context, data []byte) error {
		if failing.Load() {
			return errors.New("transport is down")
		}
		tr.mu.Lock()
		tr.sent = append(tr.sent, append([]byte(nil), data...))
		tr.mu.Unlock()
		return nil
	})

	cfg := testConfig()
	cfg.FlushInterval = 5 * time.Millisecond
	cfg.PingInterval = time.Hour
	cfg.PingTimeout = time.Hour
	cfg.UserID = "alice"
	cfg.ExitNodeID = "exit-1"

	m := New(tr, testLogger{}, cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := m.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = m.Stop(context.Background()) }()

	openCtx, openCancel := context.WithTimeout(ctx, 400*time.Millisecond)
	_, err := m.OpenStream(openCtx, map[string]any{"host": "example.com", "port": float64(443)})
	openCancel()
	if err == nil {
		t.Fatal("OpenStream succeeded while the HELLO flush kept failing")
	}

	m.mu.Lock()
	settled, helloErr := m.helloSettled, m.helloErr
	m.mu.Unlock()
	if !settled || helloErr == nil {
		t.Fatalf("failed HELLO flush left the gate pending (settled=%v err=%v)", settled, helloErr)
	}

	failing.Store(false)
	m.sendHello(ctx)

	waitFor(t, 3*time.Second, "hello gate opened after recovery", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.helloSettled && m.helloErr == nil
	})

	stream, err := m.OpenStream(ctx, map[string]any{"host": "example.com", "port": float64(443)})
	if err != nil {
		t.Fatalf("open stream after recovery: %v", err)
	}
	id := streamIDOf(t, stream)

	waitFor(t, 3*time.Second, "open frame on the wire", func() bool {
		for _, f := range tr.sentFrames(t) {
			if f.Type == FrameOpen && f.StreamID == id {
				return true
			}
		}
		return false
	})
}

func TestRemoteEpochChangeResendsHelloAndCarriesData(t *testing.T) {
	tr := newFakeTransport()
	cfg := testConfig()

	cfg.WaitOpenAck = false
	cfg.FlushInterval = 5 * time.Millisecond
	cfg.PingInterval = time.Hour
	cfg.PingTimeout = time.Hour
	cfg.UserID = "alice"
	cfg.ExitNodeID = "exit-1"

	m := New(tr, testLogger{}, cfg)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := m.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = m.Stop(context.Background()) }()

	firstEpoch := uint32(1001)
	sendFrameToMux(t, tr, &TunnelFrame{
		Epoch: firstEpoch, Type: FrameHello, Hello: &Hello{UserID: "alice", ExitNodeID: "exit-1"},
	})
	waitFor(t, 3*time.Second, "hello acked", func() bool { return m.helloAcked.Load() })

	stream, err := m.OpenStream(ctx, map[string]any{"host": "example.com", "port": float64(443)})
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	id := streamIDOf(t, stream)

	payload := []byte("before-epoch-change")
	sendFrameToMux(t, tr, &TunnelFrame{Epoch: firstEpoch, StreamID: id, Type: FrameData, Data: payload})
	buf := make([]byte, len(payload))
	_ = stream.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.ReadFull(stream, buf); err != nil {
		t.Fatalf("read before epoch change: %v", err)
	}

	before := countClientHellos(tr, t)
	secondEpoch := firstEpoch + 1
	sendFrameToMux(t, tr, &TunnelFrame{
		Epoch: secondEpoch, Type: FramePing,
	})

	waitFor(t, 3*time.Second, "epoch rotated", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.remoteEpoch == secondEpoch
	})

	waitFor(t, 3*time.Second, "hello re-sent to the new peer session", func() bool {
		return countClientHellos(tr, t) > before
	})

	stream2, err := m.OpenStream(ctx, map[string]any{"host": "example.com", "port": float64(443)})
	if err != nil {
		t.Fatalf("open stream after epoch change: %v", err)
	}
	id2 := streamIDOf(t, stream2)

	waitFor(t, 3*time.Second, "open frame after epoch change", func() bool {
		for _, f := range tr.sentFrames(t) {
			if f.Type == FrameOpen && f.StreamID == id2 {
				return true
			}
		}
		return false
	})

	payload2 := []byte("after-epoch-change")
	sendFrameToMux(t, tr, &TunnelFrame{Epoch: secondEpoch, StreamID: id2, Type: FrameData, Data: payload2})
	buf2 := make([]byte, len(payload2))
	_ = stream2.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.ReadFull(stream2, buf2); err != nil {
		t.Fatalf("read after epoch change: %v", err)
	}
	if string(buf2) != string(payload2) {
		t.Fatalf("payload after epoch change = %q", buf2)
	}
}
