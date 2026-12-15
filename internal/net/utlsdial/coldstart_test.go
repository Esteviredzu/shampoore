package utlsdial

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type blackHoleServer struct {
	ln net.Listener

	hellos     atomic.Int32
	peak       atomic.Int32
	accepted   atomic.Int32
	helloSaw   atomic.Int32
	closedOnce sync.Once
	closed     chan struct{}
	wg         sync.WaitGroup
}

func newBlackHoleServer(t *testing.T) *blackHoleServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &blackHoleServer{ln: ln, closed: make(chan struct{})}
	t.Cleanup(s.stop)

	s.wg.Add(1)
	go s.serve()
	return s
}

func (s *blackHoleServer) serve() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.accepted.Add(1)
		s.wg.Add(1)
		go s.handle(conn)
	}
}

func (s *blackHoleServer) handle(conn net.Conn) {
	defer s.wg.Done()
	defer conn.Close()

	buf := make([]byte, 4096)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, err := conn.Read(buf)
	if err != nil || n == 0 {
		return
	}
	s.helloSaw.Add(1)

	cur := s.hellos.Add(1)
	for {
		observed := s.peak.Load()
		if cur <= observed || s.peak.CompareAndSwap(observed, cur) {
			break
		}
	}
	defer s.hellos.Add(-1)

	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		if _, err := conn.Read(buf); err != nil {
			return
		}
	}
}

func (s *blackHoleServer) addr() string { return s.ln.Addr().String() }

func (s *blackHoleServer) stop() {
	s.closedOnce.Do(func() {
		close(s.closed)
		_ = s.ln.Close()
	})
	s.wg.Wait()
}

func compressHandshakeWindow(t *testing.T) {
	t.Helper()
	prevSlots := handshakePerEndpoint
	prevTimeout := tlsHandshakeTimeout
	handshakePerEndpoint = 1
	tlsHandshakeTimeout = 200 * time.Millisecond
	t.Cleanup(func() {
		handshakePerEndpoint = prevSlots
		tlsHandshakeTimeout = prevTimeout
		resetEndpointBreakerForTest()
		resetHandshakeFailuresForTest()
	})
	resetEndpointBreakerForTest()
	resetHandshakeFailuresForTest()
}

func TestColdStartKeepsOneClientHelloPerEndpoint(t *testing.T) {
	compressHandshakeWindow(t)

	srv := newBlackHoleServer(t)
	fp := Resolve(ProfileChrome)

	const dials = 4
	var wg sync.WaitGroup
	for i := 0; i < dials; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = DialContextFP(context.Background(), "tcp", srv.addr(), "media.example.test", HTTP1ALPN, fp)
		}()
	}
	wg.Wait()

	if srv.helloSaw.Load() == 0 {
		t.Fatal("no ClientHello reached the endpoint")
	}
	if peak := srv.peak.Load(); peak != 1 {
		t.Fatalf("peak concurrent ClientHellos to one endpoint = %d, want 1", peak)
	}
}

func TestRepeatedTimeoutsMakeTheNextDialFast(t *testing.T) {
	compressHandshakeWindow(t)

	prevThreshold := endpointCoolThreshold
	prevFor, prevMax := endpointCoolFor, endpointCoolForMax
	endpointCoolThreshold = 2
	endpointCoolFor = time.Minute
	endpointCoolForMax = time.Minute
	t.Cleanup(func() {
		endpointCoolThreshold = prevThreshold
		endpointCoolFor, endpointCoolForMax = prevFor, prevMax
	})

	srv := newBlackHoleServer(t)
	fp := Resolve(ProfileChrome)
	ctx := context.Background()

	for i := 0; i < 2; i++ {
		if _, err := DialContextFP(ctx, "tcp", srv.addr(), "media.example.test", HTTP1ALPN, fp); err == nil {
			t.Fatal("a silent server completed a handshake")
		}
	}
	before := srv.accepted.Load()

	begin := time.Now()
	_, err := DialContextFP(ctx, "tcp", srv.addr(), "media.example.test", HTTP1ALPN, fp)
	elapsed := time.Since(begin)
	if err == nil {
		t.Fatal("the cooling endpoint completed a handshake")
	}
	if elapsed > 100*time.Millisecond {
		t.Fatalf("the cooling endpoint still cost %s, want a fast failure", elapsed)
	}
	if after := srv.accepted.Load(); after != before {
		t.Fatalf("the cooling endpoint opened %d additional TCP connections", after-before)
	}
}
