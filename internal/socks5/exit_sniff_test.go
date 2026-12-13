package socks5

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/geofilter"
)

func domainBlockFilter(t *testing.T, rules string) *geofilter.Filter {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "p.rules"), []byte(rules+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "rules.state.json"), []byte(`{"p": true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	filter := geofilter.NewFilter(geofilter.ActionBypass)
	if err := filter.LoadDir(dir); err != nil {
		t.Fatalf("load rules: %v", err)
	}
	return filter
}

func countingListener(t *testing.T) (string, int, <-chan net.Conn, func()) {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	accepted := make(chan net.Conn, 4)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			accepted <- conn
		}
	}()
	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)
	return host, port, accepted, func() { _ = ln.Close() }
}

func echoListener(t *testing.T) (string, int, func()) {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}(conn)
		}
	}()
	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)
	return host, port, func() { _ = ln.Close() }
}

func exitHandler(t *testing.T, filter *geofilter.Filter) *RemoteHandler {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h := NewRemoteHandler(ctx, nil, testLogger{}, 4096, false)
	h.SetGeoFilter(filter, false)
	h.SetSniff(true)
	h.SetSniffBounds(300*time.Millisecond, 2048)
	return h
}

func TestExitBlocksBySNIBeforeConnect(t *testing.T) {
	host, port, accepted, stop := countingListener(t)
	defer stop()

	handler := exitHandler(t, domainBlockFilter(t, "block domain:blocked.example"))

	client, server := net.Pipe()
	defer client.Close()
	stream := &netPipeStream{conn: server, id: "sni-block", meta: map[string]any{
		"host": host, "port": float64(port),
	}}
	done := make(chan struct{})
	go func() {
		handler.handleStream(stream)
		close(done)
	}()

	hello := buildTestClientHello(t, "blocked.example")
	if _, err := client.Write(hello); err != nil {
		t.Fatalf("write client hello: %v", err)
	}

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("handleStream did not return")
	}

	select {
	case conn := <-accepted:
		_ = conn.Close()
		t.Fatal("blocked SNI destination reached the network")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestExitAllowsSniffedHostAndReplaysBytes(t *testing.T) {
	host, port, stop := echoListener(t)
	defer stop()

	handler := exitHandler(t, domainBlockFilter(t, "block domain:other.example"))

	client, server := net.Pipe()
	defer client.Close()
	stream := &netPipeStream{conn: server, id: "sni-allow", meta: map[string]any{
		"host": host, "port": float64(port),
	}}
	done := make(chan struct{})
	go func() {
		handler.handleStream(stream)
		close(done)
	}()

	payload := []byte("GET / HTTP/1.1\r\nHost: allowed.example\r\n\r\nbody")
	if _, err := client.Write(payload); err != nil {
		t.Fatalf("write: %v", err)
	}

	buf := make([]byte, len(payload))
	_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.ReadFull(client, buf); err != nil {
		t.Fatalf("read echo: %v", err)
	}
	if string(buf) != string(payload) {
		t.Fatalf("echo = %q, want %q", buf, payload)
	}
	_ = client.Close()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("handleStream did not return")
	}
}

func TestExitBlocksByHTTPHostHeader(t *testing.T) {
	host, port, accepted, stop := countingListener(t)
	defer stop()

	handler := exitHandler(t, domainBlockFilter(t, "block full:blocked.example"))

	client, server := net.Pipe()
	defer client.Close()
	stream := &netPipeStream{conn: server, id: "http-block", meta: map[string]any{
		"host": host, "port": float64(port),
	}}
	done := make(chan struct{})
	go func() {
		handler.handleStream(stream)
		close(done)
	}()

	if _, err := client.Write([]byte("GET / HTTP/1.1\r\nHost: blocked.example\r\n\r\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("handleStream did not return")
	}
	select {
	case conn := <-accepted:
		_ = conn.Close()
		t.Fatal("blocked Host header reached the network")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestExitPassesThroughNonSniffableProtocol(t *testing.T) {
	host, port, stop := echoListener(t)
	defer stop()

	handler := exitHandler(t, domainBlockFilter(t, "block 203.0.113.0/24"))

	client, server := net.Pipe()
	defer client.Close()
	stream := &netPipeStream{conn: server, id: "binary", meta: map[string]any{
		"host": host, "port": float64(port),
	}}
	done := make(chan struct{})
	go func() {
		handler.handleStream(stream)
		close(done)
	}()

	payload := []byte{0x00, 0x01, 0x02, 0x03, 0x04}
	if _, err := client.Write(payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, len(payload))
	_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.ReadFull(client, buf); err != nil {
		t.Fatalf("read echo: %v", err)
	}
	if string(buf) != string(payload) {
		t.Fatalf("echo = %v", buf)
	}
	_ = client.Close()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("handleStream did not return")
	}
}

func TestExitBlocksLiteralIPByCIDRBeforeConnect(t *testing.T) {
	host, port, accepted, stop := countingListener(t)
	defer stop()

	handler := exitHandler(t, domainBlockFilter(t, "block 127.0.0.0/8"))

	runRemoteStream(t, handler, map[string]any{"host": host, "port": float64(port)})
	select {
	case conn := <-accepted:
		_ = conn.Close()
		t.Fatal("blocked CIDR reached the network")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestExitBypassAndProxyBothAllow(t *testing.T) {
	host, port, stop := echoListener(t)
	defer stop()

	for _, rules := range []string{"bypass 127.0.0.0/8", "proxy 127.0.0.0/8"} {
		handler := exitHandler(t, domainBlockFilter(t, rules))

		client, server := net.Pipe()
		stream := &netPipeStream{conn: server, id: "allow-" + rules, meta: map[string]any{
			"host": host, "port": float64(port),
		}}
		done := make(chan struct{})
		go func() {
			handler.handleStream(stream)
			close(done)
		}()

		payload := []byte("ping")
		if _, err := client.Write(payload); err != nil {
			t.Fatalf("%s: write: %v", rules, err)
		}
		buf := make([]byte, len(payload))
		_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
		if _, err := io.ReadFull(client, buf); err != nil {
			t.Fatalf("%s: read echo: %v", rules, err)
		}
		_ = client.Close()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatalf("%s: handleStream did not return", rules)
		}
	}
}

func buildTestClientHello(t *testing.T, serverName string) []byte {
	t.Helper()
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	go func() {
		_ = tlsHandshake(client, serverName)
	}()
	_ = server.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 4096)
	n, err := server.Read(buf)
	if err != nil {
		t.Fatalf("read client hello: %v", err)
	}
	return append([]byte(nil), buf[:n]...)
}

func TestExitSkipsSniffingWithoutDomainRules(t *testing.T) {
	host, port, stop := echoListener(t)
	defer stop()

	handler := exitHandler(t, domainBlockFilter(t, "block 203.0.113.0/24"))

	client, server := net.Pipe()
	defer client.Close()
	stream := &netPipeStream{conn: server, id: "silent", meta: map[string]any{
		"host": host, "port": float64(port),
	}}

	done := make(chan struct{})
	go func() {
		handler.handleStream(stream)
		close(done)
	}()

	payload := []byte("late-data")
	if _, err := client.Write(payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, len(payload))
	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.ReadFull(client, buf); err != nil {
		t.Fatalf("read echo: %v", err)
	}
	_ = client.Close()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("handleStream did not return")
	}
}

func TestExitSniffDisabledByFlag(t *testing.T) {
	host, port, stop := echoListener(t)
	defer stop()

	handler := exitHandler(t, domainBlockFilter(t, "block domain:blocked.example"))
	handler.SetSniff(false)

	client, server := net.Pipe()
	defer client.Close()
	stream := &netPipeStream{conn: server, id: "no-sniff", meta: map[string]any{
		"host": host, "port": float64(port),
	}}
	done := make(chan struct{})
	go func() {
		handler.handleStream(stream)
		close(done)
	}()

	hello := buildTestClientHello(t, "blocked.example")
	if _, err := client.Write(hello); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, len(hello))
	_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := io.ReadFull(client, buf); err != nil {
		t.Fatalf("read echo: %v", err)
	}
	_ = client.Close()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("handleStream did not return")
	}
}
