//go:build !linux

package netdial

import "syscall"

func setTCPMaxSegment(syscall.RawConn, int) error { return nil }
