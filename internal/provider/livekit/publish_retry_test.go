package livekit

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"

	"github.com/Esteviredzu/shampoore/internal/transport"
)

type publishRecorder struct {
	mu      sync.Mutex
	calls   [][]byte
	inFligh atomic.Int64
	peak    atomic.Int64
	fn      func(data []byte, attempt int) error
}

func stubPublish(t *testing.T, fn func(data []byte, attempt int) error) *publishRecorder {
	t.Helper()
	rec := &publishRecorder{fn: fn}
	stub := func(_ *lksdk.LocalParticipant, data []byte, _ ...lksdk.DataPublishOption) error {
		cur := rec.inFligh.Add(1)
		defer rec.inFligh.Add(-1)
		for {
			peak := rec.peak.Load()
			if cur <= peak || rec.peak.CompareAndSwap(peak, cur) {
				break
			}
		}
		rec.mu.Lock()
		rec.calls = append(rec.calls, append([]byte(nil), data...))
		attempt := len(rec.calls)
		rec.mu.Unlock()
		return rec.fn(data, attempt)
	}
	publishFunc.Store(&stub)

	t.Cleanup(func() {
		inert := func(*lksdk.LocalParticipant, []byte, ...lksdk.DataPublishOption) error {
			return errors.New("test: publish after the stub was released")
		}
		publishFunc.Store(&inert)
	})
	return rec
}

func (r *publishRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

func (r *publishRecorder) payloads() [][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]byte, len(r.calls))
	copy(out, r.calls)
	return out
}

func (r *publishRecorder) waitFor(t *testing.T, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if r.count() >= n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("only %d publishes in 5s, want %d", r.count(), n)
}

func startedPipe(t *testing.T) *Pipe {
	t.Helper()
	p := newPipe(nil, "topic", "peer")
	p.UpdateLocal(&lksdk.LocalParticipant{})
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start pipe: %v", err)
	}
	t.Cleanup(func() { _ = p.Stop(context.Background()) })
	return p
}

func TestSendMessageDoesNotBlockOnPublisherBootstrap(t *testing.T) {
	p := startedPipe(t)

	gate := make(chan struct{})
	rec := stubPublish(t, func([]byte, int) error {
		<-gate
		return nil
	})

	start := time.Now()
	if err := p.SendMessage(context.Background(), []byte("hello"), ""); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("SendMessage blocked for %s on a slow publisher", elapsed)
	}

	close(gate)
	rec.waitFor(t, 1)
}

func TestPublishCallsAreSerialized(t *testing.T) {
	p := startedPipe(t)
	rec := stubPublish(t, func([]byte, int) error {
		time.Sleep(2 * time.Millisecond)
		return nil
	})

	const frames = 32
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < frames/8; j++ {
				if err := p.SendMessage(context.Background(), []byte("frame"), ""); err != nil {
					t.Errorf("SendMessage: %v", err)
				}
			}
		}()
	}
	wg.Wait()
	rec.waitFor(t, frames)

	if peak := rec.peak.Load(); peak != 1 {
		t.Fatalf("peak concurrent PublishDataPacket calls = %d, want 1", peak)
	}
}

func TestPublishQueuePreservesOrder(t *testing.T) {
	p := startedPipe(t)
	rec := stubPublish(t, func([]byte, int) error { return nil })

	for _, want := range []string{"one", "two", "three", "four"} {
		if err := p.SendMessage(context.Background(), []byte(want), ""); err != nil {
			t.Fatalf("SendMessage(%s): %v", want, err)
		}
	}
	rec.waitFor(t, 4)

	got := rec.payloads()
	for i, want := range []string{"one", "two", "three", "four"} {
		if string(got[i]) != want {
			t.Fatalf("frame %d = %q, want %q", i, got[i], want)
		}
	}
}

func TestPublishWorkerRetriesPublisherConnectFailures(t *testing.T) {
	p := startedPipe(t)
	rec := stubPublish(t, func(_ []byte, attempt int) error {
		if attempt < 3 {
			return errors.New("could not ensure publisher connected: could not connect after timeout")
		}
		return nil
	})

	if err := p.SendMessage(context.Background(), []byte("hello"), ""); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	rec.waitFor(t, 3)
	if got := p.BytesSent(); got != int64(len("hello")) {
		t.Fatalf("bytesSent = %d, want %d", got, len("hello"))
	}
}

func TestPublishWorkerResetsOnPermanentFailure(t *testing.T) {
	p := startedPipe(t)
	rec := stubPublish(t, func([]byte, int) error {
		return errors.New("livekit: message rejected")
	})

	if err := p.SendMessage(context.Background(), []byte("x"), ""); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	rec.waitFor(t, 1)
	time.Sleep(100 * time.Millisecond)
	if got := rec.count(); got != 1 {
		t.Fatalf("publish attempts = %d, want 1 for a permanent error", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := p.ReceiveMessage(ctx); !errors.Is(err, transport.ErrTransportReset) {
		t.Fatalf("receive error = %v, want ErrTransportReset", err)
	}
}

func TestPublishWorkerSkipsRetriesWhenRoomIsDisconnected(t *testing.T) {
	p := startedPipe(t)
	p.SetRoomConnectedFunc(func() bool { return false })
	rec := stubPublish(t, func([]byte, int) error {
		return errors.New("could not ensure publisher connected: could not connect after timeout")
	})

	if err := p.SendMessage(context.Background(), []byte("x"), ""); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	rec.waitFor(t, 1)
	time.Sleep(100 * time.Millisecond)
	if got := rec.count(); got != 1 {
		t.Fatalf("publish attempts = %d, want 1 while the room is down", got)
	}
}

func TestPublishTimeoutExceedsSDKConnectTimeout(t *testing.T) {
	if publishTimeout <= connectTimeout {
		t.Fatalf("publishTimeout=%s must be above connectTimeout=%s", publishTimeout, connectTimeout)
	}

	if connectTimeout != 30*time.Second {
		t.Fatalf("connectTimeout = %s, want 30s", connectTimeout)
	}
	if publishTimeout != 35*time.Second {
		t.Fatalf("publishTimeout = %s, want 35s", publishTimeout)
	}

	if publishRetryWindow < 2*publishTimeout {
		t.Fatalf("publishRetryWindow=%s does not fit two publish attempts of %s",
			publishRetryWindow, publishTimeout)
	}
}

func TestJoinTimeoutExceedsSDKConnectBudget(t *testing.T) {
	if joinTimeout <= connectTimeout {
		t.Fatalf("joinTimeout=%s must be above connectTimeout=%s", joinTimeout, connectTimeout)
	}
}

func TestRetryablePublishErrorClassification(t *testing.T) {
	cases := []struct {
		msg  string
		want bool
	}{
		{"could not ensure publisher connected: could not connect after timeout", true},
		{"datachannel not found", true},
		{"could not connect after timeout", true},
		{"livekit: message rejected", false},
		{"muxproxy: something else", false},
	}
	for _, tc := range cases {
		if got := retryablePublishError(errors.New(tc.msg)); got != tc.want {
			t.Fatalf("retryablePublishError(%q) = %v, want %v", tc.msg, got, tc.want)
		}
	}
	if retryablePublishError(nil) {
		t.Fatal("a nil error is not retryable")
	}
}

func TestHeartbeatQueuesAKeepaliveWhenIdle(t *testing.T) {
	p := startedPipe(t)
	rec := stubPublish(t, func([]byte, int) error { return nil })

	p.peerPresent.Store(true)

	p.dataSent.Store(1)
	p.dataRecv.Store(1)

	if !p.heartbeatDue(time.Now()) {
		t.Fatal("a keepalive must be due once the handshake is done and nothing was sent")
	}
	if !p.heartbeatReady() {
		t.Fatal("heartbeatReady must be true after real traffic in both directions")
	}
	p.sendHeartbeat()
	rec.waitFor(t, 1)

	if !strings.HasPrefix(string(rec.payloads()[0]), "LKHB") {
		t.Fatalf("keepalive payload = %q, want an LKHB frame", rec.payloads()[0])
	}

	if got := p.BytesSent(); got != 0 {
		t.Fatalf("keepalive counted as payload: bytesSent=%d", got)
	}
}

func TestHeartbeatNotSentBeforeHandshake(t *testing.T) {
	p := startedPipe(t)
	rec := stubPublish(t, func([]byte, int) error { return nil })

	if p.heartbeatReady() {
		t.Fatal("heartbeatReady must be false before any real traffic")
	}
	p.peerPresent.Store(true)
	if p.heartbeatReady() {
		t.Fatal("a peer without payload must not unlock keepalives")
	}

	p.dataSent.Store(1)
	if p.heartbeatReady() {
		t.Fatal("keepalives unlocked with no inbound payload")
	}

	p.dataSent.Store(0)
	p.outbound <- outboundItem{heartbeat: true}
	time.Sleep(100 * time.Millisecond)
	if got := rec.count(); got != 0 {
		t.Fatalf("a queued keepalive reached the SDK before the handshake: %d", got)
	}
}

func TestHeartbeatNotDueWithoutPeer(t *testing.T) {
	p := startedPipe(t)
	if p.heartbeatReady() {
		t.Fatal("keepalives were enabled with no peer in the room")
	}
}

func TestHeartbeatLoopKeepsTheChannelWarm(t *testing.T) {
	p := newPipe(nil, "topic", "peer")
	p.UpdateLocal(&lksdk.LocalParticipant{})
	p.heartbeatInterval = 20 * time.Millisecond
	p.heartbeatTimeout = time.Minute
	p.peerPresent.Store(true)

	p.dataSent.Store(1)
	p.dataRecv.Store(1)
	p.lastRecv.Store(time.Now().UnixNano())

	rec := stubPublish(t, func([]byte, int) error { return nil })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := p.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	rec.waitFor(t, 2)
	for _, payload := range rec.payloads() {
		if !strings.HasPrefix(string(payload), "LKHB") {
			t.Fatalf("idle traffic was %q, want only LKHB keepalives", payload)
		}
	}

	before := rec.count()
	p.lastSentNs.Store(time.Now().UnixNano())
	if p.heartbeatDue(time.Now()) {
		t.Fatal("a keepalive was due immediately after a data publish")
	}
	time.Sleep(10 * time.Millisecond)
	if got := rec.count(); got != before {
		t.Fatalf("keepalive fired inside the interval: %d -> %d", before, got)
	}
}

func TestHeartbeatNotDueWhileDataIsFlowing(t *testing.T) {
	p := startedPipe(t)
	p.peerPresent.Store(true)
	p.lastSentNs.Store(time.Now().UnixNano())

	if p.heartbeatDue(time.Now()) {
		t.Fatal("a keepalive was due right after a data publish")
	}
	if !p.heartbeatDue(time.Now().Add(pipeHeartbeatInterval)) {
		t.Fatal("a keepalive was not due after a full interval")
	}
}

func TestHeartbeatIntervalIsThreeSecondsWhenActive(t *testing.T) {
	p := startedPipe(t)
	if got := p.heartbeatIntervalNow(); got != 3*time.Second {
		t.Fatalf("Active heartbeat interval = %s, want 3s", got)
	}
}

func TestIncomingHeartbeatIsNotPayload(t *testing.T) {
	p := startedPipe(t)

	p.PushIncoming([]byte("LKHB\x00\x01"), "peer")
	if got := len(p.recvCh); got != 0 {
		t.Fatalf("heartbeat reached the mux queue: %d", got)
	}
	if p.peerHeartbeat.Load() {
		t.Fatal("pre-handshake heartbeat marked the peer alive")
	}

	p.PushIncoming([]byte("real-payload"), "peer")
	p.PushIncoming([]byte("LKHB\x00\x01"), "peer")
	if got := len(p.recvCh); got != 1 {
		t.Fatalf("heartbeat reached the mux queue after the handshake: %d", got)
	}
	if !p.peerHeartbeat.Load() {
		t.Fatal("post-handshake heartbeat did not mark the peer alive")
	}
}

func TestStopReleasesParkedWriter(t *testing.T) {
	p := startedPipe(t)

	gate := make(chan struct{})
	stubPublish(t, func([]byte, int) error {
		<-gate
		return nil
	})

	push := func(item outboundItem) bool {
		select {
		case p.outbound <- item:
			p.outboundBytes.Add(int64(len(item.data)))
			return true
		default:
			return false
		}
	}
	if !push(outboundItem{data: []byte("blocked")}) {
		t.Fatal("queue was not empty")
	}
	payload := make([]byte, maxPacketSize)
	for i := 0; i < outboundQueueSize; i++ {
		push(outboundItem{data: payload})
	}

	done := make(chan error, 1)
	go func() {
		done <- p.SendMessage(context.Background(), []byte("parked"), "")
	}()

	time.Sleep(50 * time.Millisecond)
	if err := p.Stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}
	close(gate)

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a parked writer must fail once the pipe is closed")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a parked writer was not released by Stop")
	}
}

func TestICEBypassAddrsIgnoresInvalidInput(t *testing.T) {
	if got := iceBypassAddrs(nil); len(got) != 0 {
		t.Fatalf("iceBypassAddrs(nil) = %v, want empty", got)
	}
	if got := iceBypassAddrs([]*webrtc.PeerConnection{nil}); len(got) != 0 {
		t.Fatalf("iceBypassAddrs([nil]) = %v, want empty", got)
	}
}

func TestICEServerHostParsing(t *testing.T) {
	cases := map[string]string{
		"stun:stun.example.com:3478":                "stun.example.com",
		"stuns:stun.example.com:5349":               "stun.example.com",
		"turn:turn.example.com:3478?transport=udp":  "turn.example.com",
		"turns:turn.example.com:5349?transport=tcp": "turn.example.com",
		"turn:turn.example.com:3478?transport=tcp":  "turn.example.com",
		"wss://signal.example.com":                  "",
		"https://signal.example.com":                "",
		"":                                          "",
		"not a url":                                 "",
	}
	for raw, want := range cases {
		if got := iceServerHost(raw); got != want {
			t.Fatalf("iceServerHost(%q) = %q, want %q", raw, got, want)
		}
	}
}

func TestAppendUniqueKeepsOrderAndDropsDuplicates(t *testing.T) {
	got := appendUnique([]string{"a", "b"}, "b", "c", "", "a", "d")
	want := []string{"a", "b", "c", "d"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("appendUnique = %v, want %v", got, want)
	}
}

func TestBypassHostsMergesAdvertisedICEServers(t *testing.T) {
	p := &Provider{cfg: Config{SignalURL: "wss://127.0.0.1:7880"}}
	before := p.BypassHosts()

	extra := []string{"203.0.113.9"}
	p.iceHosts.Store(&extra)
	after := p.BypassHosts()

	found := false
	for _, h := range after {
		if h == "203.0.113.9" {
			found = true
		}
	}
	if !found {
		t.Fatalf("advertised ICE host missing from bypass list: %v", after)
	}
	if len(after) <= len(before) {
		t.Fatalf("bypass list did not grow: %v -> %v", before, after)
	}
	for _, h := range before {
		seen := false
		for _, got := range after {
			if got == h {
				seen = true
			}
		}
		if !seen {
			t.Fatalf("signal host %q disappeared from the bypass list", h)
		}
	}
}
