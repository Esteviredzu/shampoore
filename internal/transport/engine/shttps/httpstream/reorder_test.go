package httpstream

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/transport"
)

func reorderProfile() MimicProfile {
	profile := mediaProfile()
	profile.UplinkPipelining = true
	profile.MaxUplinkInflight = 4
	profile.UplinkBatchWindow = 5 * time.Millisecond
	profile.ReorderTimeout = 6 * time.Second
	profile.UplinkAttemptTimeout = 700 * time.Millisecond
	profile.NackHeader = "X-Request-Missing"
	return profile.Normalize()
}

type lossyExit struct {
	next    http.Handler
	profile MimicProfile
	dropSeq uint64

	always bool

	dropped atomic.Bool
	posts   atomic.Int32
}

func (l *lossyExit) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		l.next.ServeHTTP(w, r)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		l.next.ServeHTTP(w, r)
		return
	}
	_ = r.Body.Close()
	l.posts.Add(1)

	if seq, ok := l.profile.uplinkSeq(r.Header.Get("Content-Type"), body); ok && seq == l.dropSeq {
		if l.always || l.dropped.CompareAndSwap(false, true) {
			l.dropped.Store(true)

			<-r.Context().Done()
			return
		}
	}
	replay := r.Clone(r.Context())
	replay.Body = io.NopCloser(bytes.NewReader(body))
	replay.ContentLength = int64(len(body))
	l.next.ServeHTTP(w, replay)
}

func (p MimicProfile) uplinkSeq(contentType string, body []byte) (uint64, bool) {
	raw, err := p.UnwrapUplinkBody(contentType, body)
	if err != nil {
		return 0, false
	}
	frame, err := decodeFrameMagic(p.frameMagicBytes(), raw, p.maxWireFrame())
	if err != nil {
		return 0, false
	}
	return frame.Seq, true
}

type stripNack struct {
	next http.Handler
	name string
}

func (s stripNack) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.next.ServeHTTP(&nackStripper{ResponseWriter: w, name: s.name}, r)
}

type nackStripper struct {
	http.ResponseWriter
	name    string
	applied bool
}

func (n *nackStripper) stamp() {
	if n.applied {
		return
	}
	n.applied = true
	n.ResponseWriter.Header().Del(n.name)
}

func (n *nackStripper) WriteHeader(status int) {
	n.stamp()
	n.ResponseWriter.WriteHeader(status)
}

func (n *nackStripper) Write(b []byte) (int, error) {
	n.stamp()
	return n.ResponseWriter.Write(b)
}

func (n *nackStripper) Flush() {
	n.stamp()
	if f, ok := n.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (n *nackStripper) Unwrap() http.ResponseWriter { return n.ResponseWriter }

func newReorderClient(t *testing.T, profile MimicProfile, handler http.Handler) (*Client, *lossyExit) {
	t.Helper()
	return newReorderClientOpts(t, profile, handler, false)
}

func newReorderClientOpts(t *testing.T, profile MimicProfile, handler http.Handler, dropAlways bool) (*Client, *lossyExit) {
	t.Helper()
	exit := &lossyExit{next: handler, profile: profile, dropSeq: 1, always: dropAlways}
	srv, httpClient, _, _ := newH2Server(t, exit)

	cfg := ClientConfig{
		BaseURL:          srv.URL,
		Secret:           testSecret,
		Namespace:        testNamespace,
		UserID:           "alice",
		ExitNodeID:       "42",
		HTTPClient:       httpClient,
		Logger:           testLogger{},
		MaxMessageSize:   4 << 10,
		AckInterval:      50 * time.Millisecond,
		ReadIdleTimeout:  5 * time.Second,
		ReconnectDelay:   10 * time.Millisecond,
		ReconnectMax:     50 * time.Millisecond,
		MaxUplinkRetries: 2,
	}
	client, err := NewClient(profile, cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return client, exit
}

func TestLostFirstPostIsRetransmittedBeforeTheReorderDeadline(t *testing.T) {
	profile := reorderProfile()
	received := make(chan string, 16)
	onSession := func(ctx context.Context, sess *Session) error {
		for {
			data, err := sess.Receive(ctx)
			if err != nil {
				return err
			}
			received <- string(data)
		}
	}
	handler := NewHandler(profile, testServerConfig(nil), onSession)
	if err := handler.Err(); err != nil {
		t.Fatalf("handler: %v", err)
	}
	t.Cleanup(func() { _ = handler.Close() })

	client, exit := newReorderClient(t, profile, handler)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	startClient(t, client, ctx)

	want := []string{"one", "two", "three", "four"}
	for _, msg := range want {
		if err := client.Send(ctx, []byte(msg)); err != nil {
			t.Fatalf("send %q: %v", msg, err)
		}
		time.Sleep(120 * time.Millisecond)
	}

	deadline := time.After(profile.ReorderTimeout - 500*time.Millisecond)
	var got []string
	for len(got) < len(want) {
		select {
		case msg := <-received:
			got = append(got, msg)
		case <-deadline:
			t.Fatalf("reorder deadline passed with %d/%d delivered: %v (dropped=%v posts=%d)",
				len(got), len(want), got, exit.dropped.Load(), exit.posts.Load())
		}
	}

	if !exit.dropped.Load() {
		t.Fatal("the exit never dropped seq=1, the test proves nothing")
	}

	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("delivery order = %v, want %v", got, want)
		}
	}
	if posts := exit.posts.Load(); posts < int32(len(want)+1) {
		t.Fatalf("posted %d requests, want at least %d (one retransmit)", posts, len(want)+1)
	}

	if err := client.Send(ctx, []byte("after")); err != nil {
		t.Fatalf("send after recovery: %v", err)
	}
	select {
	case msg := <-received:
		if msg != "after" {
			t.Fatalf("received %q after recovery, want %q", msg, "after")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the session did not accept traffic after the retransmit")
	}
}

func TestReorderDeadlineStillResetsAnUnrepairedHole(t *testing.T) {
	profile := reorderProfile()
	profile.ReorderTimeout = 400 * time.Millisecond
	profile = profile.Normalize()

	handler := NewHandler(profile, testServerConfig(nil), echoSession)
	if err := handler.Err(); err != nil {
		t.Fatalf("handler: %v", err)
	}
	t.Cleanup(func() { _ = handler.Close() })

	client, exit := newReorderClientOpts(t, profile, stripNack{next: handler, name: profile.NackHeader}, true)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	startClient(t, client, ctx)

	for _, msg := range []string{"one", "two", "three"} {
		if err := client.Send(ctx, []byte(msg)); err != nil {
			t.Fatalf("send %q: %v", msg, err)
		}
		time.Sleep(100 * time.Millisecond)
	}

	recvCtx, recvCancel := context.WithTimeout(ctx, 6*time.Second)
	defer recvCancel()
	if _, err := client.Receive(recvCtx); err == nil {
		t.Fatal("a permanently missing sequence must not deliver anything")
	}
	if !exit.dropped.Load() {
		t.Fatal("the exit never dropped seq=1")
	}
}

func TestRetransmitReusesTheOriginalSequence(t *testing.T) {
	profile := reorderProfile()
	client, err := NewClient(profile, ClientConfig{
		BaseURL: "https://example.test",
		Secret:  testSecret,
		Logger:  testLogger{},
		HTTPClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, io.EOF
		})},
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	record := &uplinkFrame{seq: 7, wire: []byte("frame"), useful: 5, messages: 1}
	record.noteSent()
	client.registerFrame(record)

	found := client.frameFor(7)
	if found != record {
		t.Fatalf("frameFor(7) = %v, want the registered record", found)
	}
	if found.seq != 7 {
		t.Fatalf("retransmit record seq = %d, want 7", found.seq)
	}

	client.unregisterFrame(7)
	if got := client.frameFor(7); got != nil {
		t.Fatal("an acknowledged sequence stayed in the retransmit table")
	}
}

func TestHintDoesNotEvictOlderFrames(t *testing.T) {
	c := &Client{frames: make(map[uint64]*uplinkFrame)}
	first := &uplinkFrame{seq: 1}
	third := &uplinkFrame{seq: 3}
	c.registerFrame(first)
	c.registerFrame(third)

	c.handleUplinkHint(context.Background(), 3, "3", "")

	if c.frameFor(1) != first {
		t.Fatal("the older unacknowledged frame was evicted by a later echo")
	}
	if c.frameFor(3) != nil {
		t.Fatal("the acknowledged frame stayed in the retransmit table")
	}
}

func TestRetransmitIsRateLimitedAfterTheFirstHint(t *testing.T) {
	record := &uplinkFrame{seq: 3}
	now := time.Now()

	if !record.allowResend(now) {
		t.Fatal("the first hint must always be honoured")
	}
	if record.allowResend(now.Add(uplinkNackResendGap / 2)) {
		t.Fatal("a second hint inside the quiet window must be ignored")
	}
	if !record.allowResend(now.Add(uplinkNackResendGap * 2)) {
		t.Fatal("a hint after the quiet window must be honoured")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

var _ = sync.Once{}
var _ = transport.ErrTransportReset
