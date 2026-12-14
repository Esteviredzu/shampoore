//go:build linux

package netdial

import (
	"syscall"

	"golang.org/x/sys/unix"
)

func setTCPMaxSegment(c syscall.RawConn, maxSeg int) error {
	var sockErr error
	if err := c.Control(func(fd uintptr) {
		sockErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_MAXSEG, maxSeg)
	}); err != nil {
		return err
	}
	return sockErr
}
