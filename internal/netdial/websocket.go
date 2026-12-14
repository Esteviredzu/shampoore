package netdial

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

var defaultWebSocketOnce sync.Once

const WebSocketHandshakeTimeout = 45 * time.Second

func installDefaultWebSocketDialer() {
	defaultWebSocketOnce.Do(func() {
		d := websocket.DefaultDialer
		if d == nil {
			return
		}
		d.NetDialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			return DialContext(ctx, network, address)
		}

		d.NetDial = nil
		if d.HandshakeTimeout <= 0 {
			d.HandshakeTimeout = WebSocketHandshakeTimeout
		}
	})
}
