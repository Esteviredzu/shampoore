package muxproxy

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type flakyOpenMux struct {
	failures int
	opens    int
	err      error
}

func (m *flakyOpenMux) Start(context.Context) error { return nil }
func (m *flakyOpenMux) Stop(context.Context) error  { return nil }

func (m *flakyOpenMux) OpenStream(context.Context, map[string]any) (multiplexing.Stream, error) {
	m.opens++
	if m.opens <= m.failures {
		return nil, m.err
	}
	return &streamConn{bufferedTestConn: newBufferedTestConn()}, nil
}

func (m *flakyOpenMux) AcceptStream(context.Context) (multiplexing.Stream, error) {
	return nil, errors.New("not used")
}

func TestOpenDatagramStreamRetriesUntilSessionIsReady(t *testing.T) {
	prevSleep := udpOpenSleep
	udpOpenSleep = func(time.Duration) {}
	t.Cleanup(func() { udpOpenSleep = prevSleep })

	mux := &flakyOpenMux{failures: 3, err: errHelloPendingForTest()}

	stream, err := openDatagramStream(mux, "example.com", 443)
	if err != nil {
		t.Fatalf("openDatagramStream: %v", err)
	}
	_ = stream.Close()

	if mux.opens != 4 {
		t.Fatalf("OpenStream attempts = %d, want 4 (3 failures + success)", mux.opens)
	}
}

func TestOpenDatagramStreamDoesNotRetryPermanentErrors(t *testing.T) {
	prevSleep := udpOpenSleep
	udpOpenSleep = func(time.Duration) {}
	t.Cleanup(func() { udpOpenSleep = prevSleep })

	permanent := errors.New("tunnel: session was rejected")
	mux := &flakyOpenMux{failures: 5, err: permanent}

	if _, err := openDatagramStream(mux, "example.com", 443); !errors.Is(err, permanent) {
		t.Fatalf("err = %v, want the permanent error", err)
	}
	if mux.opens != 1 {
		t.Fatalf("OpenStream attempts = %d, want 1 for a permanent failure", mux.opens)
	}
}

func TestRetryableOpenErrorClassification(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{transport.ErrTransportReset, true},
		{context.DeadlineExceeded, true},
		{context.Canceled, true},
		{errors.New("tunnel: hello handshake is still pending"), true},
		{errors.New("tunnel: multiplexer is not started"), true},
		{errors.New("tunnel: session was rejected"), false},
		{errors.New("netdial: no route to host"), false},
		{nil, false},
	}
	for _, tc := range cases {
		if got := retryableOpenError(tc.err); got != tc.want {
			t.Errorf("retryableOpenError(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

func errHelloPendingForTest() error { return errors.New("tunnel: hello handshake is still pending") }
