package sws

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/Esteviredzu/shampoore/internal/transport/netpolicy"
)

func TestEmbeddedShapeIsSharedAcrossPackages(t *testing.T) {
	parsed, err := ParseBytes(Embedded())
	if err != nil {
		t.Fatalf("ParseBytes(Embedded()): %v", err)
	}
	def := Default()
	if parsed.Frame != def.Frame || parsed.Batch != def.Batch || parsed.Pulse != def.Pulse ||
		parsed.Lifecycle != def.Lifecycle || parsed.Decoy != def.Decoy {
		t.Fatalf("embedded profile does not match Default(): %+v vs %+v", parsed, def)
	}
	if !reflect.DeepEqual(shapeDefaults, def) {
		t.Fatalf("sws defaults = %+v, want %+v", shapeDefaults, def)
	}
}

func TestShapeConstantsSatisfyRuntimeInvariants(t *testing.T) {
	d := Default()

	if maxWSPayload < maxFrameSize || maxFrameSize < frameHeaderSize {
		t.Fatalf("frame limits are not ordered: message=%d frame=%d header=%d",
			maxWSPayload, maxFrameSize, frameHeaderSize)
	}
	if int(frameVersion) != d.Frame.FrameVersion {
		t.Fatalf("frame version = %d, profile declares %d", frameVersion, d.Frame.FrameVersion)
	}
	if maxWSPayload != d.Frame.MaxMessageBytes {
		t.Fatalf("max message = %d, profile = %d", maxWSPayload, d.Frame.MaxMessageBytes)
	}
	if sendQueueCap < 1 {
		t.Fatalf("send queue capacity = %d", sendQueueCap)
	}
	if maxBatchPayload < frameHeaderSize {
		t.Fatalf("batch threshold %d is smaller than one frame header", maxBatchPayload)
	}
	if batchBaseDelay <= 0 || batchBaseDelay > 100*time.Millisecond {
		t.Fatalf("batch window = %s, want a short coalescing window", batchBaseDelay)
	}
	if writeTimeout <= 0 {
		t.Fatalf("write timeout = %s", writeTimeout)
	}
	if pingInterval <= 0 || readIdleLimit < 2*pingInterval {
		t.Fatalf("read idle %s must cover at least two ping intervals (%s)", readIdleLimit, pingInterval)
	}
	if idlePingInterval <= pingInterval || deepPingInterval <= idlePingInterval {
		t.Fatalf("idle timers must grow: active=%s idle=%s deep=%s",
			pingInterval, idlePingInterval, deepPingInterval)
	}
	if defaultReconnectDelay <= 0 || reconnectMaxDelay < defaultReconnectDelay {
		t.Fatalf("reconnect range = %s..%s", defaultReconnectDelay, reconnectMaxDelay)
	}
	if rotateIdleWindow <= 0 || defaultRotationMax <= defaultRotationMin {
		t.Fatalf("rotation windows = idle %s, range %s..%s",
			rotateIdleWindow, defaultRotationMin, defaultRotationMax)
	}
	if defaultWarmupMaxDelay < defaultWarmupMinDelay {
		t.Fatalf("warmup range inverted: %s..%s", defaultWarmupMinDelay, defaultWarmupMaxDelay)
	}
	if !d.Padding.On() {
		t.Fatal("the reference profile must keep padding enabled")
	}
}

func TestTransportAppliesShapeOverrides(t *testing.T) {
	cfg := testConfig("ws://example.test", true)
	cfg.Shape = Shape{
		Batch: Batch{WindowMs: 1, JitterMs: 2, MaxBytes: 4096, QueueCapacity: 8},
		Pulse: Pulse{PingIntervalMs: 1500, ReadIdleMs: 2500},
		Frame: Frame{MaxFrameBytes: 2048},
		Rate:  Rate{MaxRateKBps: 64, BurstBytes: 8192},
		Decoy: Decoy{TickIntervalMs: 42},
		Lifecycle: Lifecycle{
			WarmupMinMs: 10, WarmupMaxMs: 20,
			RotationMinMs: 30000, RotationMaxMs: 60000,
			ReconnectBaseMs: 500, ReconnectMaxMs: 4000, RotateIdleMs: 300,
		},
	}
	tr := NewTransport(cfg, testLogger{})
	defer func() { _ = tr.Stop(context.Background()) }()

	if got := tr.pingEvery(); got != 1500*time.Millisecond {
		t.Fatalf("pingEvery = %s", got)
	}

	if got := tr.pingWait(); got != netpolicy.QuietLinkFloor {
		t.Fatalf("pingWait = %s, want the quiet-link floor %s", got, netpolicy.QuietLinkFloor)
	}
	if got := tr.MaxMessageSize(); got != 2048 {
		t.Fatalf("MaxMessageSize = %d", got)
	}
	if got := tr.queueCapacity(); got != 8 {
		t.Fatalf("queueCapacity = %d", got)
	}
	if got := tr.batchLimit(); got != 4096 {
		t.Fatalf("batchLimit = %d", got)
	}
	if tr.lim == nil || tr.burst != 8192 {
		t.Fatalf("rate limiter not installed: lim=%v burst=%d", tr.lim, tr.burst)
	}
	for i := 0; i < 100; i++ {
		d := tr.nextFlushDelay()
		if d < time.Millisecond || d >= 3*time.Millisecond {
			t.Fatalf("nextFlushDelay = %s outside 1..3ms", d)
		}
	}
	if d := tr.nextWarmupPause(); d < 10*time.Millisecond || d > 20*time.Millisecond {
		t.Fatalf("nextWarmupPause = %s", d)
	}
	if d := tr.nextRotationDelay(); d < 30*time.Second || d > time.Minute {
		t.Fatalf("nextRotationDelay = %s", d)
	}
}

func waitActive(t *testing.T, tr *wsTransport) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		tr.connMu.Lock()
		active := tr.active
		tr.connMu.Unlock()
		if active != nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("transport did not connect")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestSendHonorsMaxRate(t *testing.T) {
	var total atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{}
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			kind, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if kind != websocket.TextMessage {
				t.Errorf("uplink frame type = %d, want text", kind)
			}

			if wire, ok := unwrapDownlink(data); ok {
				if msgs, ok := decodeFrame(wire); ok {
					got := 0
					for _, msg := range msgs {
						got += len(msg)
					}
					total.Add(int64(got))
					continue
				}
				total.Add(int64(len(wire)))
				continue
			}
			total.Add(int64(len(data)))
		}
	}))
	defer srv.Close()

	cfg := testConfig(srv.URL, false)
	cfg.Shape = Shape{
		Frame: Frame{MaxFrameBytes: 1024},
		Rate:  Rate{MaxRateKBps: 32, BurstBytes: 4096},
	}
	tr := NewTransport(cfg, testLogger{})
	tr.reconnectDelay = 20 * time.Millisecond
	cancel := startTransport(t, tr)
	defer cancel()
	defer stopWithTimeout(t, tr)

	waitActive(t, tr)

	payload := make([]byte, 12*1024)
	start := time.Now()
	if err := tr.Send(context.Background(), payload); err != nil {
		t.Fatalf("send: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed < 200*time.Millisecond {
		t.Fatalf("12 KiB at 32 KiB/s finished in %s: the limiter is not applied", elapsed)
	}
	deadline := time.Now().Add(2 * time.Second)
	for total.Load() < int64(len(payload)) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	if got := total.Load(); got < int64(len(payload)) {
		t.Fatalf("server received %d payload bytes, want at least %d", got, len(payload))
	}
}

func TestEncodedFrameUsesShapePadding(t *testing.T) {
	pad := Padding{MinTotalBytes: 512, MaxExtraBytes: 64, SmallExtraBytes: 8}
	pad.SetEnabled(true)

	small := []byte("hi")
	for i := 0; i < 200; i++ {
		frame := encodeFrame([][]byte{small}, false, true, pad)
		target := len(frame) - frameHeaderSize
		if target < 512 || target > 575 {
			t.Fatalf("small frame target %d outside 512..575", target)
		}
	}
	large := make([]byte, 1024)
	for i := 0; i < 200; i++ {
		frame := encodeFrame([][]byte{large}, false, true, pad)
		extra := len(frame) - frameHeaderSize - len(large)
		if extra < 0 || extra > 7 {
			t.Fatalf("large frame pad %d outside 0..7", extra)
		}
	}
	if got := encodeFrame([][]byte{small}, false, false, pad); len(got) != frameHeaderSize+len(small) {
		t.Fatalf("padding disabled still grew the frame to %d", len(got))
	}
}
