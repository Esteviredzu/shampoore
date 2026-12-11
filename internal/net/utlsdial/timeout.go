package utlsdial

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
)

func HandshakeTimeout(err error) bool {
	if err == nil {
		return false
	}

	if errors.Is(err, context.Canceled) {
		return false
	}

	msg := strings.ToLower(err.Error())

	stage := strings.Contains(msg, "tls handshake") ||
		strings.Contains(msg, "handshake timeout") ||
		strings.Contains(msg, "client hello") ||
		strings.Contains(msg, "dial tcp") ||
		strings.Contains(msg, "dial udp")
	if !stage {
		return false
	}

	timeout := errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		strings.Contains(msg, "i/o timeout") ||
		strings.Contains(msg, "context deadline exceeded") ||
		strings.Contains(msg, "timeout")
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		timeout = true
	}
	return timeout
}
