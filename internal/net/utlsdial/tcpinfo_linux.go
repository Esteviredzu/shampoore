//go:build linux

package utlsdial

import (
	"net"
	"syscall"

	"golang.org/x/sys/unix"
)

func tcpRetransmits(conn net.Conn) (retransmits, unacked int64) {
	sc, ok := conn.(syscall.Conn)
	if !ok {
		return 0, 0
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return 0, 0
	}
	var info *unix.TCPInfo
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		info, sockErr = unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
	}); err != nil {
		return 0, 0
	}
	if sockErr != nil || info == nil {
		return 0, 0
	}
	return int64(info.Retransmits), int64(info.Unacked)
}
