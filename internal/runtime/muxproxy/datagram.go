package muxproxy

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/Esteviredzu/shampoore/internal/multiplexing"
)

const datagramIdleTimeout = 60 * time.Second

const readActivityGrace = 5 * time.Second

type datagramAddr string

func (a datagramAddr) Network() string { return "udp" }
func (a datagramAddr) String() string  { return string(a) }

type datagramStream struct {
	stream multiplexing.Stream
	remote net.Addr

	readMu sync.Mutex

	mu       sync.Mutex
	closed   bool
	lastData time.Time
}

func newDatagramStream(stream multiplexing.Stream, remote net.Addr) *datagramStream {
	d := &datagramStream{stream: stream, remote: remote, lastData: time.Now()}
	d.rearmReadDeadline()
	return d
}

func (d *datagramStream) LocalAddr() net.Addr  { return datagramAddr("udp") }
func (d *datagramStream) RemoteAddr() net.Addr { return d.remote }

func (d *datagramStream) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	d.mu.Unlock()
	return d.stream.Close()
}

func (d *datagramStream) touched() {
	d.mu.Lock()
	d.lastData = time.Now()
	closed := d.closed
	d.mu.Unlock()
	if !closed {
		d.rearmReadDeadline()
	}
}

func (d *datagramStream) rearmReadDeadline() {
	if d.stream == nil {
		return
	}
	_ = d.stream.SetReadDeadline(time.Now().Add(datagramIdleTimeout + readActivityGrace))
}

func (d *datagramStream) SetDeadline(t time.Time) error {
	if err := d.stream.SetReadDeadline(t); err != nil {
		return err
	}
	return d.stream.SetWriteDeadline(t)
}

func (d *datagramStream) SetReadDeadline(t time.Time) error  { return d.stream.SetReadDeadline(t) }
func (d *datagramStream) SetWriteDeadline(t time.Time) error { return d.stream.SetWriteDeadline(t) }

func (d *datagramStream) WriteTo(p []byte, _ net.Addr) (int, error) {
	if len(p) > 65535 {
		return 0, errors.New("muxproxy: datagram too large")
	}
	buf := make([]byte, 2+len(p))
	binary.BigEndian.PutUint16(buf[:2], uint16(len(p)))
	copy(buf[2:], p)
	if _, err := d.stream.Write(buf); err != nil {
		return 0, err
	}
	d.touched()
	return len(p), nil
}

func (d *datagramStream) ReadFrom(p []byte) (int, net.Addr, error) {
	d.readMu.Lock()
	defer d.readMu.Unlock()

	hdr := make([]byte, 2)
	if _, err := io.ReadFull(d.stream, hdr); err != nil {
		return 0, nil, datagramReadError(err)
	}
	n := int(binary.BigEndian.Uint16(hdr))
	if n == 0 {
		return 0, d.remote, nil
	}
	if n > len(p) {
		discard := make([]byte, n)
		_, _ = io.ReadFull(d.stream, discard)
		return 0, nil, errors.New("muxproxy: datagram too large for buffer")
	}
	if _, err := io.ReadFull(d.stream, p[:n]); err != nil {
		return 0, nil, datagramReadError(err)
	}
	d.touched()
	return n, d.remote, nil
}

func datagramReadError(err error) error {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return os.ErrDeadlineExceeded
	}
	return err
}
