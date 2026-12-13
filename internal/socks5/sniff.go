package socks5

import (
	"io"
	"net"
	"time"

	"github.com/Esteviredzu/shampoore/internal/sniff"
)

const (
	defaultPeekBytes = 4096

	defaultPeekTimeout = 1500 * time.Millisecond
)

func inspectDestination(stream io.Reader, port int, timeout time.Duration, limit int) (host string, buffered []byte, needMore bool) {
	if timeout <= 0 {
		timeout = defaultPeekTimeout
	}
	if limit <= 0 {
		limit = defaultPeekBytes
	}

	if deadline, ok := stream.(interface{ SetReadDeadline(time.Time) error }); ok {
		_ = deadline.SetReadDeadline(time.Now().Add(timeout))
		defer func() { _ = deadline.SetReadDeadline(time.Time{}) }()
	}

	buf := make([]byte, limit)
	total := 0
	for total < limit {
		n, err := stream.Read(buf[total:])
		total += n
		if total > 0 {
			res, sniffErr := sniff.Sniff(buf[:total])
			if sniffErr != nil {

				return "", buf[:total], false
			}
			if res.Host != "" {
				return res.Host, buf[:total], false
			}
			if !res.NeedMore {

				return "", buf[:total], false
			}
		}
		if err != nil {
			if err == io.EOF {
				return "", buf[:total], false
			}
			if ne, ok := err.(net.Error); ok && ne.Timeout() {

				return "", buf[:total], true
			}
			return "", buf[:total], false
		}
	}
	return "", buf[:total], false
}
