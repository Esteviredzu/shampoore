package netdial

import (
	"context"
	"net"
)

type ProtectedDialer struct{}

func NewProtectedDialer() ProtectedDialer { return ProtectedDialer{} }

func (ProtectedDialer) Dial(network, addr string) (net.Conn, error) {
	return DialContext(context.Background(), network, addr)
}

func (ProtectedDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	return DialContext(ctx, network, addr)
}

var _ = ProtectedDialer{}
