package app

import (
	"context"
	"errors"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type failingStartTransport struct{}

func (failingStartTransport) Start(context.Context) error {
	return errors.New("external board is unavailable")
}
func (failingStartTransport) Stop(context.Context) error         { return nil }
func (failingStartTransport) Send(context.Context, []byte) error { return nil }
func (failingStartTransport) Receive(context.Context) ([]byte, error) {
	return nil, errors.New("not started")
}
func (failingStartTransport) MaxMessageSize() int   { return 1 << 20 }
func (failingStartTransport) BytesDelivered() int64 { return 0 }
func (failingStartTransport) BytesAcked() int64     { return 0 }

func TestSingleSessionServerPropagatesTransportStartError(t *testing.T) {
	srv := NewSingleSessionServer(failingStartTransport{}, logging.New("single-session-test", false),
		tunnel.Config{}, auth.NewRegistry(), nil)
	sinkCalled := false
	srv.SetTransportSink(func(string, transport.Transport) (func(), <-chan struct{}) {
		sinkCalled = true
		return func() {}, nil
	})
	err := srv.Start(context.Background())
	if err == nil {
		t.Fatal("Start returned nil, want the transport error")
	}
	if sinkCalled {
		t.Fatal("sink was registered even though the transport failed to start")
	}
}

var _ transport.Transport = failingStartTransport{}
