package muxproxy

import (
	"context"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/geofilter"
)

func withFilter(t *testing.T, text string, unknown bool) *geofilter.Filter {
	t.Helper()
	dir := t.TempDir()
	if err := writeRuleFiles(dir, text); err != nil {
		t.Fatal(err)
	}
	f := geofilter.NewFilter(geofilter.ActionProxy)
	if err := f.LoadDir(dir); err != nil {
		t.Fatal(err)
	}
	SetGeoFilter(f, unknown)
	t.Cleanup(func() { SetGeoFilter(nil, false) })
	return f
}

func TestActionForUsesAddress(t *testing.T) {
	withFilter(t, "block 10.0.0.0/8\n", false)
	action, matched := actionFor(filterFn(t), false, "", netip.MustParseAddr("10.1.2.3"))
	if !matched || action != geofilter.ActionBlock {
		t.Fatalf("got %q/%v", action, matched)
	}
}

func TestActionForUsesHostBeforeAddress(t *testing.T) {
	dir := t.TempDir()
	if err := writeRuleFiles(dir, "block domain:blocked.example\nbypass 10.0.0.0/8\n"); err != nil {
		t.Fatal(err)
	}
	f := geofilter.NewFilter(geofilter.ActionProxy)
	if err := f.LoadDir(dir); err != nil {
		t.Fatal(err)
	}
	action, matched := actionFor(f, false, "blocked.example", netip.MustParseAddr("10.1.1.1"))
	if !matched || action != geofilter.ActionBlock {
		t.Fatalf("host rule lost: %q/%v", action, matched)
	}
}

func TestBlockUnknownBlocksUnmatched(t *testing.T) {
	dir := t.TempDir()
	if err := writeRuleFiles(dir, "block 10.0.0.0/8\n"); err != nil {
		t.Fatal(err)
	}
	f := geofilter.NewFilter(geofilter.ActionProxy)
	if err := f.LoadDir(dir); err != nil {
		t.Fatal(err)
	}
	action, matched := actionFor(f, true, "", netip.MustParseAddr("8.8.8.8"))
	if !matched || action != geofilter.ActionBlock {
		t.Fatalf("unknown destination was not blocked: %q/%v", action, matched)
	}
}

func TestNilFilterDoesNotMatch(t *testing.T) {
	if _, matched := actionFor(nil, false, "example.com", netip.Addr{}); matched {
		t.Fatal("nil filter matched")
	}
}

func TestDNSInterceptorIsInstalledAndCleared(t *testing.T) {
	hook := &fakeDNS{}
	SetDNSInterceptor(hook)
	_, _, _, _, got := snapshot()
	if got != hook {
		t.Fatal("interceptor was not installed")
	}
	ClearDNSInterceptor(nil)
	_, _, _, _, got = snapshot()
	if got != nil {
		t.Fatal("interceptor was not cleared")
	}
}

func TestDNSPacketConnAnswersLocally(t *testing.T) {
	hook := &fakeDNS{reply: []byte{0, 1, 2, 3}}
	conn := newDNSPacketConn(hook)
	defer conn.Close()

	query := []byte("query")
	if _, err := conn.WriteTo(query, &net.UDPAddr{IP: net.IPv4(1, 2, 3, 4), Port: 53}); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, 64)
	n, addr, err := conn.ReadFrom(buf)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if n != len(hook.reply) || string(buf[:n]) != string(hook.reply) {
		t.Fatalf("reply = %v, want %v", buf[:n], hook.reply)
	}
	if addr == nil {
		t.Fatal("missing reply address")
	}
	if hook.payload == nil || string(hook.payload) != string(query) {
		t.Fatalf("interceptor payload = %q", hook.payload)
	}
}

func TestDNSPacketConnDropsUnhandled(t *testing.T) {
	conn := newDNSPacketConn(&fakeDNS{handled: false})
	defer conn.Close()
	if _, err := conn.WriteTo([]byte("q"), &net.UDPAddr{}); err != nil {
		t.Fatalf("unhandled query must not error: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		buf := make([]byte, 8)
		_, _, err := conn.ReadFrom(buf)
		done <- err
	}()
	_ = conn.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("read on a closed DNS conn must fail")
		}
	case <-time.After(time.Second):
		t.Fatal("ReadFrom did not unblock after Close")
	}
}

type fakeDNS struct {
	reply   []byte
	handled bool
	set     bool
	payload []byte
}

func (f *fakeDNS) InterceptDNS(_ context.Context, payload []byte) ([]byte, bool) {
	f.payload = append([]byte(nil), payload...)
	f.set = true
	if f.reply != nil {
		return f.reply, true
	}
	return nil, f.handled
}

func filterFn(t *testing.T) *geofilter.Filter {
	t.Helper()
	_, _, f, _, _ := snapshot()
	if f == nil {
		t.Fatal("no filter installed")
	}
	return f
}

func writeRuleFiles(dir, text string) error {
	return writeFile(dir, "p.rules", text)
}

func writeFile(dir, name, content string) error {
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		return err
	}
	if name == "rules.state.json" {
		return nil
	}
	return os.WriteFile(filepath.Join(dir, "rules.state.json"), []byte(`{"p": true}`), 0o644)
}
