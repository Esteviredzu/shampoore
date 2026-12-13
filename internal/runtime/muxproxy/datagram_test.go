package muxproxy

import (
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/multiplexing"
)

type deadlineStream struct {
	mu        sync.Mutex
	deadlines []time.Time
	data      []byte
	pos       int
	readErr   error
	closed    bool

	honourDeadline bool
}

func (s *deadlineStream) Read(p []byte) (int, error) {
	if s.readErr != nil {
		return 0, s.readErr
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.honourDeadline && !s.deadlines[len(s.deadlines)-1].IsZero() &&
		!time.Now().Before(s.deadlines[len(s.deadlines)-1]) {
		return 0, os.ErrDeadlineExceeded
	}
	if s.pos >= len(s.data) {
		return 0, io.EOF
	}
	written := copy(p, s.data[s.pos:])
	s.pos += written
	return written, nil
}

func (s *deadlineStream) Write(p []byte) (int, error) { return len(p), nil }
func (s *deadlineStream) Close() error                { s.closed = true; return nil }
func (s *deadlineStream) ID() string                  { return "datagram-test" }
func (s *deadlineStream) Metadata() map[string]any    { return nil }
func (s *deadlineStream) Closed() bool                { return s.closed }
func (s *deadlineStream) LocalAddr() net.Addr         { return dummyAddr("tunnel") }
func (s *deadlineStream) RemoteAddr() net.Addr        { return dummyAddr("tunnel") }
func (s *deadlineStream) SetDeadline(t time.Time) error {
	return s.SetReadDeadline(t)
}

func (s *deadlineStream) SetReadDeadline(t time.Time) error {
	s.mu.Lock()
	s.deadlines = append(s.deadlines, t)
	s.mu.Unlock()
	return nil
}

func (s *deadlineStream) SetWriteDeadline(time.Time) error { return nil }

func (s *deadlineStream) lastDeadline() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.deadlines) == 0 {
		return time.Time{}
	}
	return s.deadlines[len(s.deadlines)-1]
}

type dummyAddr string

func (d dummyAddr) Network() string { return "tunnel" }
func (d dummyAddr) String() string  { return string(d) }

func TestDatagramStreamArmsReadDeadline(t *testing.T) {
	stream := &deadlineStream{}
	d := newDatagramStream(stream, dummyAddr("remote"))

	deadline := stream.lastDeadline()
	if deadline.IsZero() {
		t.Fatal("no read deadline was armed on creation")
	}
	want := time.Now().Add(datagramIdleTimeout + readActivityGrace)
	if delta := deadline.Sub(want); delta < -5*time.Second || delta > 5*time.Second {
		t.Fatalf("deadline %v is not near %v", deadline, want)
	}
	_ = d.Close()
}

func TestDatagramStreamRenewsDeadlineOnData(t *testing.T) {

	data := []byte{0, 3, 'a', 'b', 'c', 0, 2, 'x', 'y'}
	stream := &deadlineStream{data: data}
	d := newDatagramStream(stream, dummyAddr("remote"))
	first := stream.lastDeadline()

	time.Sleep(5 * time.Millisecond)
	buf := make([]byte, 16)
	if _, _, err := d.ReadFrom(buf); err != nil {
		t.Fatalf("first read: %v", err)
	}
	second := stream.lastDeadline()
	if !second.After(first) {
		t.Fatalf("deadline was not renewed: %v -> %v", first, second)
	}
}

func TestDatagramStreamSurfacesIdleDeadline(t *testing.T) {
	stream := &deadlineStream{honourDeadline: true}
	d := newDatagramStream(stream, dummyAddr("remote"))

	_ = d.SetReadDeadline(time.Now().Add(-time.Second))

	buf := make([]byte, 16)
	if _, _, err := d.ReadFrom(buf); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("err = %v, want os.ErrDeadlineExceeded", err)
	}
}

func TestDatagramStreamWriteToFramesAndTouches(t *testing.T) {
	stream := &deadlineStream{}
	d := newDatagramStream(stream, dummyAddr("remote"))
	before := stream.lastDeadline()

	time.Sleep(5 * time.Millisecond)
	if n, err := d.WriteTo([]byte("abcd"), nil); err != nil || n != 4 {
		t.Fatalf("write = %d, %v", n, err)
	}
	if after := stream.lastDeadline(); !after.After(before) {
		t.Fatalf("outbound datagram did not renew the deadline")
	}
}

func TestDatagramStreamRejectsOversize(t *testing.T) {
	stream := &deadlineStream{}
	d := newDatagramStream(stream, dummyAddr("remote"))
	if _, err := d.WriteTo(make([]byte, 70000), nil); err == nil {
		t.Fatal("oversize datagram was accepted")
	}
}

var _ multiplexing.Stream = (*deadlineStream)(nil)
var _ net.PacketConn = (*datagramStream)(nil)
