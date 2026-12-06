//go:build linux && !android

package netdial

import (
	"context"
	"net"
	"testing"

	"golang.org/x/sys/unix"
)

func TestEnableTUNMarkerAppliesSocketMark(t *testing.T) {
	if !EnableTUNMarker() {
		t.Skip("SO_MARK is not permitted in this environment")
	}
	t.Cleanup(func() { SetMarker(0) })
	if !MarkerEnabled() {
		t.Fatal("marker was not enabled")
	}

	lc := net.ListenConfig{Control: Control}
	pc, err := lc.ListenPacket(context.Background(), "udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer pc.Close()

	raw, err := pc.(*net.UDPConn).SyscallConn()
	if err != nil {
		t.Fatalf("syscall conn: %v", err)
	}
	var mark int
	if err := raw.Control(func(fd uintptr) {
		mark, err = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_MARK)
	}); err != nil {
		t.Fatalf("control: %v", err)
	}
	if mark != TUNMark {
		t.Fatalf("socket mark = %d, want %d", mark, TUNMark)
	}
}
