package netdial

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
)

func TestProtectedDialerUsesNetdialControl(t *testing.T) {
	var protected atomic.Int32
	SetProtector(func(int) bool {
		protected.Add(1)
		return true
	})
	t.Cleanup(func() { SetProtector(nil) })

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go func() {
		conn, acceptErr := ln.Accept()
		if acceptErr == nil {
			_ = conn.Close()
		}
	}()

	dialer := NewProtectedDialer()
	conn, err := dialer.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	_ = conn.Close()

	if protected.Load() == 0 {
		t.Fatal("ProtectedDialer created a socket without calling the protector; ICE traffic would enter the TUN")
	}
}

func TestProtectedDialerHonoursContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := NewProtectedDialer().DialContext(ctx, "tcp", "127.0.0.1:1"); err == nil {
		t.Fatal("DialContext ignored an already-cancelled context")
	}
}
