package muxproxy

import (
	"context"
	"net"
	"os"
	"sync"
	"time"
)

const dnsQueryTimeout = 10 * time.Second

const dnsReplyCap = 32

type pendingReply struct {
	payload []byte
	from    net.Addr
}

type dnsPacketConn struct {
	hook dnsInterceptor

	mu      sync.Mutex
	cond    *sync.Cond
	closed  bool
	replies []pendingReply

	readDeadline  time.Time
	writeDeadline time.Time
	readTimer     *time.Timer

	local net.Addr
}

func newDNSPacketConn(hook dnsInterceptor) *dnsPacketConn {
	c := &dnsPacketConn{
		hook:  hook,
		local: &net.UDPAddr{IP: net.IPv4zero, Port: dnsPort},
	}
	c.cond = sync.NewCond(&c.mu)
	return c
}

func (c *dnsPacketConn) SetLocalAddr(addr net.Addr) {
	if addr == nil {
		return
	}
	c.mu.Lock()
	c.local = addr
	c.mu.Unlock()
}

func (c *dnsPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		if c.closed {
			return 0, nil, net.ErrClosed
		}
		if len(c.replies) > 0 {
			reply := c.replies[0]
			c.replies[0] = pendingReply{}
			c.replies = c.replies[1:]
			n := copy(p, reply.payload)
			return n, reply.from, nil
		}
		if c.readExpiredLocked() {
			return 0, nil, os.ErrDeadlineExceeded
		}
		c.cond.Wait()
	}
}

func (c *dnsPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	c.mu.Lock()
	closed := c.closed
	expired := c.writeExpiredLocked()
	c.mu.Unlock()
	if closed {
		return 0, net.ErrClosed
	}
	if expired {
		return 0, os.ErrDeadlineExceeded
	}

	payload := append([]byte(nil), p...)
	ctx, cancel := context.WithTimeout(context.Background(), dnsQueryTimeout)
	reply, handled := c.hook.InterceptDNS(ctx, payload)
	cancel()
	if !handled {

		return len(p), nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0, net.ErrClosed
	}

	if len(c.replies) >= dnsReplyCap {
		c.replies = c.replies[1:]
	}
	c.replies = append(c.replies, pendingReply{payload: reply, from: addr})
	c.cond.Signal()
	return len(p), nil
}

func (c *dnsPacketConn) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.stopReadTimerLocked()
	c.mu.Unlock()
	c.cond.Broadcast()
	return nil
}

func (c *dnsPacketConn) LocalAddr() net.Addr {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.local
}

func (c *dnsPacketConn) SetDeadline(t time.Time) error {
	if err := c.SetReadDeadline(t); err != nil {
		return err
	}
	return c.SetWriteDeadline(t)
}

func (c *dnsPacketConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	c.readDeadline = t
	c.stopReadTimerLocked()
	if !t.IsZero() {
		d := time.Until(t)
		if d < 0 {
			d = 0
		}
		c.readTimer = time.AfterFunc(d, func() {
			c.mu.Lock()
			c.readTimer = nil
			c.mu.Unlock()
			c.cond.Broadcast()
		})
	}
	expired := c.readExpiredLocked()
	c.mu.Unlock()
	if expired {
		c.cond.Broadcast()
	}
	return nil
}

func (c *dnsPacketConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.writeDeadline = t
	c.mu.Unlock()
	return nil
}

func (c *dnsPacketConn) stopReadTimerLocked() {
	if c.readTimer != nil {
		c.readTimer.Stop()
		c.readTimer = nil
	}
}

func (c *dnsPacketConn) readExpiredLocked() bool {
	return !c.readDeadline.IsZero() && !time.Now().Before(c.readDeadline)
}

func (c *dnsPacketConn) writeExpiredLocked() bool {
	return !c.writeDeadline.IsZero() && !time.Now().Before(c.writeDeadline)
}

var _ net.PacketConn = (*dnsPacketConn)(nil)
