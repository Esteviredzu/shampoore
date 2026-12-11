package utlsdial

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
)

func TestHandshakeTimeoutRecognisesShapedDial(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "tls handshake context deadline",
			err: fmt.Errorf("utlsdial: tls handshake draw.example.com: %w",
				context.DeadlineExceeded),
			want: true,
		},
		{
			name: "tls handshake i/o timeout",
			err:  errors.New("utlsdial: tls handshake draw.example.com: read tcp: i/o timeout"),
			want: true,
		},
		{
			name: "websocket handshake timeout",
			err:  errors.New("dial: websocket: handshake timeout"),
			want: true,
		},
		{
			name: "dial tcp timeout",
			err:  fmt.Errorf("utlsdial: dial tcp 10.0.0.1:443: %w", timeoutErr{}),
			want: true,
		},
		{
			name: "plain eof after established session",
			err:  errors.New("raw_ws: read: EOF"),
			want: false,
		},
		{
			name: "cancelled dial on network change",
			err:  fmt.Errorf("dial: %w", context.Canceled),
			want: false,
		},
		{
			name: "connection reset",
			err:  errors.New("raw_ws: read: connection reset by peer"),
			want: false,
		},
		{
			name: "refused",
			err:  errors.New("dial tcp 10.0.0.1:443: connect: connection refused"),
			want: false,
		},
		{
			name: "downlink idle timeout",
			err:  errors.New("httpstream: downlink idle timeout"),
			want: false,
		},
		{name: "nil", err: nil, want: false},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			if got := HandshakeTimeout(tc.err); got != tc.want {
				t.Fatalf("HandshakeTimeout(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }

var _ net.Error = timeoutErr{}
