package httpstream

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/transport"
)

func pipelinedProfile() MimicProfile {
	profile := mediaProfile()
	profile.UplinkPipelining = true
	profile.MaxUplinkInflight = 4
	profile.UplinkBatchWindow = 5 * time.Millisecond
	return profile.Normalize()
}

func TestPipelinedSendDoesNotWaitForTheAck(t *testing.T) {
	profile := pipelinedProfile()
	var posts atomic.Int32
	release := make(chan struct{})
	var once sync.Once
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			posts.Add(1)
			<-release
		}
		w.WriteHeader(http.StatusNoContent)
	})
	srv := httptest.NewTLSServer(handler)
	defer srv.Close()
	defer once.Do(func() { close(release) })

	cfg := ClientConfig{
		BaseURL:         srv.URL,
		Secret:          testSecret,
		Namespace:       testNamespace,
		UserID:          "alice",
		ExitNodeID:      "42",
		HTTPClient:      srv.Client(),
		Logger:          testLogger{},
		MaxMessageSize:  4 << 10,
		AckInterval:     time.Second,
		ReadIdleTimeout: time.Second,
		ReconnectDelay:  10 * time.Millisecond,
		ReconnectMax:    50 * time.Millisecond,
	}
	client, err := NewClient(profile, cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	startClient(t, client, ctx)

	start := time.Now()
	for i := 0; i < 4; i++ {
		sendCtx, sendCancel := context.WithTimeout(ctx, time.Second)
		err := client.Send(sendCtx, []byte("progress"))
		sendCancel()
		if err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("pipelined sends took %s, they should not wait for the ack", elapsed)
	}
	once.Do(func() { close(release) })
}

func TestStrictSendStillWaitsForTheAck(t *testing.T) {
	profile := mediaProfile().Normalize()
	if profile.UplinkPipelining {
		t.Fatal("the generic media profile must not pipeline uploads")
	}
	release := make(chan struct{})
	var once sync.Once
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			<-release

			w.Header().Set(profile.AckHeader, requestAckSeq(t, r, profile))
		}
		w.WriteHeader(http.StatusNoContent)
	})
	srv := httptest.NewTLSServer(handler)
	defer srv.Close()
	defer once.Do(func() { close(release) })

	cfg := ClientConfig{
		BaseURL:         srv.URL,
		Secret:          testSecret,
		Namespace:       testNamespace,
		UserID:          "alice",
		ExitNodeID:      "42",
		HTTPClient:      srv.Client(),
		Logger:          testLogger{},
		MaxMessageSize:  4 << 10,
		AckInterval:     time.Second,
		ReadIdleTimeout: time.Second,
		ReconnectDelay:  10 * time.Millisecond,
		ReconnectMax:    50 * time.Millisecond,
	}
	client, err := NewClient(profile, cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	startClient(t, client, ctx)

	done := make(chan error, 1)
	go func() {
		done <- client.Send(ctx, []byte("progress"))
	}()
	select {
	case err := <-done:
		t.Fatalf("strict Send returned early: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	once.Do(func() { close(release) })
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("strict send: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("strict Send never completed after the ack")
	}
}

func TestOutOfOrderAckIsRetryableWhenPipelined(t *testing.T) {
	profile := pipelinedProfile()
	var posts atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			w.WriteHeader(http.StatusOK)
			return
		}

		n := posts.Add(1)
		w.Header().Set(profile.AckHeader, "1")
		if n > 3 {
			w.Header().Set(profile.AckHeader, "")
		}
		w.WriteHeader(http.StatusNoContent)
	})
	srv := httptest.NewTLSServer(handler)
	defer srv.Close()

	cfg := ClientConfig{
		BaseURL:          srv.URL,
		Secret:           testSecret,
		Namespace:        testNamespace,
		UserID:           "alice",
		ExitNodeID:       "42",
		HTTPClient:       srv.Client(),
		Logger:           testLogger{},
		MaxMessageSize:   4 << 10,
		AckInterval:      time.Second,
		ReadIdleTimeout:  time.Second,
		ReconnectDelay:   10 * time.Millisecond,
		ReconnectMax:     50 * time.Millisecond,
		MaxUplinkRetries: 1,
	}
	client, err := NewClient(profile, cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	startClient(t, client, ctx)

	if err := client.Send(ctx, []byte("progress")); err != nil {
		t.Fatalf("pipelined send: %v", err)
	}

	recvCtx, recvCancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer recvCancel()
	if _, err := client.Receive(recvCtx); err != nil && !errorsIs(recvCtx.Err(), err) {
		t.Fatalf("out-of-order acknowledgement broke the session: %v", err)
	}
}

func errorsIs(ctxErr error, err error) bool {
	if ctxErr != nil && err == ctxErr {
		return true
	}
	return false
}

func requestAckSeq(t *testing.T, r *http.Request, profile MimicProfile) string {
	t.Helper()
	body := readAll(t, r)
	raw, err := profile.UnwrapUplinkBody(r.Header.Get("Content-Type"), body)
	if err != nil {
		t.Fatalf("unwrap uplink body: %v", err)
	}
	frame, err := decodeFrame(raw, profile.maxWireFrame())
	if err != nil {
		t.Fatalf("decode frame: %v", err)
	}
	return strconv.FormatUint(frame.Seq, 10)
}

func readAll(t *testing.T, r *http.Request) []byte {
	t.Helper()
	data, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return data
}

func TestUplinkPaddingStaysCompact(t *testing.T) {
	profile := mediaProfile()
	profile.UplinkPadMin = 96
	profile.UplinkPadMax = 900
	profile = profile.Normalize()
	for size := 0; size < 4096; size += 97 {
		pad := profile.UplinkPad(size)
		if pad < 0 {
			t.Fatalf("negative padding for size %d", size)
		}
		if profile.UplinkPadMax > 0 && size < profile.UplinkPadMax && size+pad > profile.UplinkPadMax {
			t.Fatalf("size %d padded to %d, above the compact ceiling", size, size+pad)
		}
	}
}

var _ = transport.ErrTransportReset
