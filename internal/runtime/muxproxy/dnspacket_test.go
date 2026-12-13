package muxproxy

import (
	"context"
	"errors"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	dnsmessage "golang.org/x/net/dns/dnsmessage"
)

type echoDNS struct {
	mu    sync.Mutex
	delay time.Duration
	calls int
}

func (e *echoDNS) InterceptDNS(ctx context.Context, payload []byte) ([]byte, bool) {
	e.mu.Lock()
	e.calls++
	delay := e.delay
	e.mu.Unlock()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, false
		}
	}
	return append([]byte("reply:"), payload...), true
}

func (e *echoDNS) count() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

func TestDNSPacketConnHonoursReadDeadline(t *testing.T) {
	conn := newDNSPacketConn(&echoDNS{})
	defer conn.Close()

	if err := conn.SetReadDeadline(time.Now().Add(40 * time.Millisecond)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	buf := make([]byte, 64)
	start := time.Now()
	_, _, err := conn.ReadFrom(buf)
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("err = %v, want os.ErrDeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("deadline honoured after %s", elapsed)
	}
}

func TestDNSPacketConnDeadlineDoesNotFireEarly(t *testing.T) {
	conn := newDNSPacketConn(&echoDNS{})
	defer conn.Close()

	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.WriteTo([]byte("hello"), &net.UDPAddr{IP: net.IPv4(1, 1, 1, 1), Port: 53}); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, 64)
	n, _, err := conn.ReadFrom(buf)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if got := string(buf[:n]); got != "reply:hello" {
		t.Fatalf("reply = %q", got)
	}
}

func TestDNSPacketConnCloseUnblocksReader(t *testing.T) {
	conn := newDNSPacketConn(&echoDNS{})
	done := make(chan error, 1)
	go func() {
		buf := make([]byte, 16)
		_, _, err := conn.ReadFrom(buf)
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)
	_ = conn.Close()
	select {
	case err := <-done:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("err = %v, want net.ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("ReadFrom did not unblock after Close")
	}
}

func TestDNSPacketConnQueuesConcurrentReplies(t *testing.T) {
	conn := newDNSPacketConn(&echoDNS{})
	defer conn.Close()

	queries := []string{"one", "two", "three", "four"}
	for _, q := range queries {
		if _, err := conn.WriteTo([]byte(q), &net.UDPAddr{IP: net.IPv4(9, 9, 9, 9), Port: 53}); err != nil {
			t.Fatalf("write %q: %v", q, err)
		}
	}

	got := make([]string, 0, len(queries))
	buf := make([]byte, 64)
	for range queries {
		if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		n, _, err := conn.ReadFrom(buf)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		got = append(got, string(buf[:n]))
	}
	for i, q := range queries {
		want := "reply:" + q
		if got[i] != want {
			t.Fatalf("reply %d = %q, want %q (all: %v)", i, got[i], want, got)
		}
	}
}

func TestDNSPacketConnLocalAddr(t *testing.T) {
	conn := newDNSPacketConn(&echoDNS{})
	defer conn.Close()
	if got := conn.LocalAddr().String(); got != "0.0.0.0:53" {
		t.Fatalf("default local = %q", got)
	}

	want := &net.UDPAddr{IP: net.IPv4(172, 19, 0, 1), Port: 53}
	conn.SetLocalAddr(want)
	if got := conn.LocalAddr(); got.String() != want.String() {
		t.Fatalf("local = %q, want %q", got, want)
	}
}

func TestDNSPacketConnHonoursWriteDeadline(t *testing.T) {
	conn := newDNSPacketConn(&echoDNS{})
	defer conn.Close()

	if err := conn.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.WriteTo([]byte("x"), &net.UDPAddr{Port: 53}); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("err = %v, want os.ErrDeadlineExceeded", err)
	}
}

func TestDNSPacketConnDropsUnhandledQuietly(t *testing.T) {
	conn := newDNSPacketConn(dropAllDNS{})
	defer conn.Close()

	if _, err := conn.WriteTo([]byte("q"), &net.UDPAddr{IP: net.IPv4(1, 1, 1, 1), Port: 53}); err != nil {
		t.Fatalf("unhandled write must not error: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(30 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 16)
	if _, _, err := conn.ReadFrom(buf); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("err = %v, want a deadline (nothing queued)", err)
	}
}

type dropAllDNS struct{}

func (dropAllDNS) InterceptDNS(context.Context, []byte) ([]byte, bool) { return nil, false }

func TestDNSPacketConnReplyQueueIsBounded(t *testing.T) {
	conn := newDNSPacketConn(&echoDNS{})
	defer conn.Close()

	for i := 0; i < dnsReplyCap*2; i++ {
		if _, err := conn.WriteTo([]byte("q"), &net.UDPAddr{Port: 53}); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	conn.mu.Lock()
	queued := len(conn.replies)
	conn.mu.Unlock()
	if queued > dnsReplyCap {
		t.Fatalf("queued %d replies, cap is %d", queued, dnsReplyCap)
	}
}

func TestDialUDPOnPort53AnswersWithTransactionID(t *testing.T) {
	const wantID = 0x7a69

	hook := &idEchoDNS{}
	SetDNSInterceptor(hook)
	t.Cleanup(func() { ClearDNSInterceptor(nil) })

	SetMux(&tunnelMux{}, true)
	t.Cleanup(func() { SetMux(nil, true) })

	pc, err := (&MuxProxy{}).DialUDP(udpMeta("1.1.1.1:53"))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer pc.Close()

	if got := pc.LocalAddr().String(); got != "1.1.1.1:53" {
		t.Fatalf("local = %q, want the destination address", got)
	}

	query := dnsQueryPayload(t, "example.com", dnsmessage.TypeA, wantID)
	if _, err := pc.WriteTo(query, &net.UDPAddr{IP: net.IPv4(172, 19, 0, 1), Port: 40000}); err != nil {
		t.Fatalf("write: %v", err)
	}

	if err := pc.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 512)
	n, addr, err := pc.ReadFrom(buf)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if addr == nil {
		t.Fatal("reply has no source address")
	}
	var p dnsmessage.Parser
	header, err := p.Start(buf[:n])
	if err != nil {
		t.Fatalf("parse reply: %v", err)
	}
	if header.ID != wantID {
		t.Fatalf("reply ID = %#x, want %#x", header.ID, wantID)
	}
	if hook.calls == 0 {
		t.Fatal("interceptor was bypassed")
	}
}

type idEchoDNS struct {
	mu    sync.Mutex
	calls int
}

func (h *idEchoDNS) InterceptDNS(_ context.Context, payload []byte) ([]byte, bool) {
	h.mu.Lock()
	h.calls++
	h.mu.Unlock()
	var p dnsmessage.Parser
	header, err := p.Start(payload)
	if err != nil {
		return nil, false
	}
	q, err := p.Question()
	if err != nil {
		return nil, false
	}
	reply := dnsmessage.NewBuilder(nil, dnsmessage.Header{
		ID:                 header.ID,
		Response:           true,
		RecursionDesired:   header.RecursionDesired,
		RecursionAvailable: true,
	})
	reply.EnableCompression()
	if err := reply.StartQuestions(); err != nil {
		return nil, false
	}
	if err := reply.Question(q); err != nil {
		return nil, false
	}
	out, err := reply.Finish()
	if err != nil {
		return nil, false
	}
	return out, true
}

func dnsQueryPayload(t *testing.T, host string, qtype dnsmessage.Type, id uint16) []byte {
	t.Helper()
	name, err := dnsmessage.NewName(host + ".")
	if err != nil {
		t.Fatalf("name: %v", err)
	}
	builder := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: id, RecursionDesired: true})
	builder.EnableCompression()
	if err := builder.StartQuestions(); err != nil {
		t.Fatal(err)
	}
	if err := builder.Question(dnsmessage.Question{Name: name, Type: qtype, Class: dnsmessage.ClassINET}); err != nil {
		t.Fatal(err)
	}
	payload, err := builder.Finish()
	if err != nil {
		t.Fatal(err)
	}
	return payload
}
