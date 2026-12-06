//go:build linux && !android

package netdial

import "golang.org/x/sys/unix"

func setSocketMark(fd, mark int) error {
	return unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_MARK, mark)
}
