//go:build !linux

package utlsdial

import "net"

func tcpRetransmits(net.Conn) (retransmits, unacked int64) { return 0, 0 }
