package utlsdial

import (
	"log"
	"net"
	"sync"
	"time"
)

var handshakeLogf = log.Printf

const handshakeFailureTTL = 60 * time.Second

const handshakeMSS = 1200

type handshakeFailure struct {
	addr     string
	count    int
	lastSeen time.Time
}

type handshakeFailures struct {
	mu      sync.Mutex
	entries map[string]handshakeFailure
}

var failedHandshakes = &handshakeFailures{entries: map[string]handshakeFailure{}}

func (h *handshakeFailures) retryPlan(addr string) (exclude map[string]bool, maxSeg int, failures int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	prev, ok := h.entries[HostFromAddr(addr)]
	if !ok || time.Since(prev.lastSeen) > handshakeFailureTTL {
		return nil, 0, 0
	}
	return map[string]bool{prev.addr: true}, handshakeMSS, prev.count
}

func (h *handshakeFailures) noteFailure(host, failedAddr string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.entries == nil {
		h.entries = map[string]handshakeFailure{}
	}
	prev, ok := h.entries[host]
	if !ok || time.Since(prev.lastSeen) > handshakeFailureTTL {
		prev = handshakeFailure{}
	}
	prev.addr = failedAddr
	prev.count++
	prev.lastSeen = time.Now()
	h.entries[host] = prev
}

func (h *handshakeFailures) forget(host string) {
	h.mu.Lock()
	delete(h.entries, host)
	h.mu.Unlock()
}

func resetHandshakeFailuresForTest() {
	failedHandshakes.mu.Lock()
	failedHandshakes.entries = map[string]handshakeFailure{}
	failedHandshakes.mu.Unlock()
}

type countingConn struct {
	net.Conn
	written int64
}

func (c *countingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.written += int64(n)
	return n, err
}

func logHandshakeFailure(raw net.Conn, wrote int64, tcpTook time.Duration, err error) {
	remote := "?"
	if ra := raw.RemoteAddr(); ra != nil {
		remote = ra.String()
	}
	family := "?"
	if host, _, splitErr := net.SplitHostPort(remote); splitErr == nil {
		family = "4"
		if ip := net.ParseIP(host); ip != nil && ip.To4() == nil {
			family = "6"
		}
	}
	retransmits, unacked := tcpRetransmits(raw)
	handshakeLogf("utlsdial: tls handshake failed remote=%s family=%s tcp_ms=%d wrote_bytes=%d retransmits=%d unacked=%d: %v",
		remote, family, tcpTook.Milliseconds(), wrote, retransmits, unacked, err)
}
