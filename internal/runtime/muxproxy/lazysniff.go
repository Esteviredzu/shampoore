package muxproxy

import (
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/Esteviredzu/shampoore/internal/sniff"
)

const (
	sniffPrefixLimit = 4096

	sniffWriteTimeout = 1500 * time.Millisecond
)

var errSniffBlocked = errors.New("muxproxy: destination blocked by rule")

type sniffDecision int

const (
	sniffTunnel sniffDecision = iota

	sniffDirect

	sniffBlock
)

type openFunc func(host string) (net.Conn, error)

type lazySniffConn struct {
	local net.Addr

	remote net.Addr

	resolve func(prefix []byte) (host string, decision sniffDecision)

	open openFunc

	direct func() (net.Conn, error)

	timeout time.Duration

	limit int

	mu   sync.Mutex
	cond *sync.Cond

	prefix    []byte
	conn      net.Conn
	err       error
	closed    bool
	resolving bool

	readDeadline  time.Time
	writeDeadline time.Time

	timer *time.Timer
}

func newLazySniffConn(local, remote net.Addr, resolve func([]byte) (string, sniffDecision), open openFunc) *lazySniffConn {
	c := &lazySniffConn{
		local:   local,
		remote:  remote,
		resolve: resolve,
		open:    open,
		timeout: sniffWriteTimeout,
		limit:   sniffPrefixLimit,
	}
	c.cond = sync.NewCond(&c.mu)
	return c
}

func (c *lazySniffConn) messageComplete() bool {
	if len(c.prefix) == 0 {
		return false
	}
	if len(c.prefix) >= c.limit {
		return true
	}
	res, err := sniff.Sniff(c.prefix)
	if err != nil {
		return true
	}
	return !res.NeedMore
}

func (c *lazySniffConn) connectLocked() {
	if c.conn != nil || c.err != nil || c.closed || c.resolving {
		return
	}
	c.resolving = true
	prefix := c.prefix
	c.mu.Unlock()

	var (
		host     string
		decision = sniffTunnel
	)
	if c.resolve != nil {
		host, decision = c.resolve(prefix)
	}

	var (
		conn net.Conn
		err  error
	)

	switch {
	case decision == sniffBlock:
		err = errSniffBlocked
	case decision == sniffDirect && c.direct != nil:
		conn, err = c.direct()
		if err != nil {

			conn, err = c.open(host)
		}
	default:
		conn, err = c.open(host)
	}

	c.mu.Lock()
	c.resolving = false
	if err != nil {
		c.err = err
		c.cond.Broadcast()
		return
	}

	if len(prefix) > 0 {
		if _, werr := conn.Write(prefix); werr != nil {
			_ = conn.Close()
			c.err = werr
			c.cond.Broadcast()
			return
		}
	}
	c.prefix = nil
	c.conn = conn
	if !c.readDeadline.IsZero() {
		_ = conn.SetReadDeadline(c.readDeadline)
	}
	if !c.writeDeadline.IsZero() {
		_ = conn.SetWriteDeadline(c.writeDeadline)
	}
	c.cond.Broadcast()
}

func (c *lazySniffConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	for c.resolving {
		c.cond.Wait()
	}
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		return 0, err
	}
	if c.conn != nil {
		conn := c.conn
		c.mu.Unlock()
		return conn.Write(p)
	}
	if c.closed {
		c.mu.Unlock()
		return 0, net.ErrClosed
	}

	remaining := c.limit - len(c.prefix)
	take := len(p)
	if take > remaining {
		take = remaining
	}
	if take > 0 {
		c.prefix = append(c.prefix, p[:take]...)
	}
	tail := p[take:]
	complete := c.messageComplete()

	if !complete {

		c.cond.Broadcast()
		c.mu.Unlock()
		return len(p), nil
	}

	c.connectLocked()
	conn := c.conn
	err := c.err
	c.mu.Unlock()

	if err != nil {
		return 0, err
	}
	if len(tail) == 0 {
		return len(p), nil
	}
	if _, werr := conn.Write(tail); werr != nil {
		return 0, werr
	}
	return len(p), nil
}

func (c *lazySniffConn) Read(p []byte) (int, error) {
	c.mu.Lock()

	for c.resolving {
		c.cond.Wait()
	}
	if c.conn == nil && c.err == nil && !c.closed {

		c.armTimeoutLocked()
		for c.conn == nil && c.err == nil && !c.closed && !c.messageComplete() && !c.timedOutLocked() {
			c.cond.Wait()
		}
		c.stopTimerLocked()
		if c.conn == nil && c.err == nil && !c.closed {

			c.connectLocked()
		}
	}
	conn := c.conn
	err := c.err
	closed := c.closed
	c.mu.Unlock()

	if err != nil {
		return 0, err
	}
	if conn == nil {
		if closed {
			return 0, net.ErrClosed
		}
		return 0, io.EOF
	}
	return conn.Read(p)
}

func (c *lazySniffConn) armTimeoutLocked() {
	if c.timer != nil {
		return
	}
	timeout := c.timeout
	if timeout <= 0 {
		timeout = sniffWriteTimeout
	}
	c.timer = time.AfterFunc(timeout, func() {
		c.mu.Lock()
		c.timer = nil
		c.cond.Broadcast()
		c.mu.Unlock()
	})
}

func (c *lazySniffConn) stopTimerLocked() {
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
}

func (c *lazySniffConn) timedOutLocked() bool { return c.timer == nil }

func (c *lazySniffConn) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.stopTimerLocked()
	conn := c.conn
	c.cond.Broadcast()
	c.mu.Unlock()
	if conn != nil {
		return conn.Close()
	}
	return nil
}

func (c *lazySniffConn) LocalAddr() net.Addr  { return c.local }
func (c *lazySniffConn) RemoteAddr() net.Addr { return c.remote }

func (c *lazySniffConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	c.readDeadline = t
	c.writeDeadline = t
	conn := c.conn
	c.mu.Unlock()
	if conn != nil {
		return conn.SetDeadline(t)
	}
	return nil
}

func (c *lazySniffConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	c.readDeadline = t
	conn := c.conn
	c.mu.Unlock()
	if conn != nil {
		return conn.SetReadDeadline(t)
	}
	return nil
}

func (c *lazySniffConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.writeDeadline = t
	conn := c.conn
	c.mu.Unlock()
	if conn != nil {
		return conn.SetWriteDeadline(t)
	}
	return nil
}

func (c *lazySniffConn) CloseWrite() error {
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()
	if conn == nil {
		return nil
	}
	if cw, ok := conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

func (c *lazySniffConn) CloseRead() error {
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()
	if conn == nil {
		return nil
	}
	if cr, ok := conn.(interface{ CloseRead() error }); ok {
		return cr.CloseRead()
	}
	return nil
}

var _ net.Conn = (*lazySniffConn)(nil)
