package netdial

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"strings"
	"sync/atomic"
	"testing"
)

func TestDialContextCallsProtector(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		conn.Close()
	}()

	var calls atomic.Int32
	SetProtector(func(fd int) bool {
		if fd < 0 {
			t.Errorf("invalid fd: %d", fd)
		}
		calls.Add(1)
		return true
	})
	defer SetProtector(nil)

	conn, err := DialContext(context.Background(), "tcp4", ln.Addr().String())
	if err != nil {
		t.Fatalf("direct dial: %v", err)
	}
	conn.Close()

	if calls.Load() == 0 {
		t.Fatal("socket protector was not called")
	}
}

func TestDialContextAbortsWhenProtectFails(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	SetProtector(func(int) bool { return false })
	defer SetProtector(nil)

	if conn, err := DialContext(context.Background(), "tcp4", ln.Addr().String()); err == nil {
		conn.Close()
		t.Fatal("dial must fail when the socket cannot be protected")
	}
}

func TestNetdialWarnsWithoutProtector(t *testing.T) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		if c, aerr := ln.Accept(); aerr == nil {
			_ = c.Close()
		}
	}()

	SetProtector(nil)
	SetMarker(0)
	resetUnprotectedWarning()
	t.Cleanup(func() {
		SetProtector(nil)
		SetMarker(0)
		resetUnprotectedWarning()
	})

	var warnings atomic.Int32
	var lastMsg atomic.Value
	warnLogf = func(format string, args ...any) {
		warnings.Add(1)
		lastMsg.Store(fmt.Sprintf(format, args...))
	}
	t.Cleanup(func() { warnLogf = log.Printf })

	conn, err := DialContext(context.Background(), "tcp4", ln.Addr().String())
	if err != nil {
		t.Fatalf("direct dial: %v", err)
	}
	_ = conn.Close()

	if warnings.Load() == 0 {
		t.Fatal("no warning was logged for an unprotected direct socket")
	}
	msg, _ := lastMsg.Load().(string)
	if !strings.Contains(msg, "unprotected") {
		t.Fatalf("warning = %q, want it to mention the unprotected socket", msg)
	}

	warnings.Store(0)
	conn, err = DialContext(context.Background(), "tcp4", ln.Addr().String())
	if err != nil {
		t.Fatalf("second direct dial: %v", err)
	}
	_ = conn.Close()
	if warnings.Load() != 0 {
		t.Fatalf("warning repeated %d times, want it rate limited", warnings.Load())
	}
}

func TestDialContextExcludingSkipsExcludedLiteral(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	addr := ln.Addr().String()

	if _, err := DialContextExcluding(context.Background(), "tcp", addr, nil, 0); err != nil {
		t.Fatalf("plain dial: %v", err)
	}
	_, err = DialContextExcluding(context.Background(), "tcp", addr, map[string]bool{addr: true}, 0)
	if !errors.Is(err, ErrAllAddressesExcluded) {
		t.Fatalf("dial with the only address excluded = %v, want ErrAllAddressesExcluded", err)
	}

	conn, err := DialContextExcluding(context.Background(), "tcp", addr, nil, 1200)
	if err != nil {
		t.Fatalf("dial with TCP_MAXSEG: %v", err)
	}
	_ = conn.Close()
}
