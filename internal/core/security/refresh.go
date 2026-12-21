package security

import "time"

func SetHandshakeRefreshWindow(d time.Duration) func() {
	if d <= 0 {
		return func() {}
	}
	prev := handshakeRefreshInterval
	handshakeRefreshInterval = d
	return func() { handshakeRefreshInterval = prev }
}
