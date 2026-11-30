package provisioner

import (
	"crypto/ed25519"
	"crypto/rand"
	"net"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

func newTestHostKey(t *testing.T) ssh.PublicKey {
	t.Helper()
	pub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestKnownHostsCallbackVerifiesHostKey(t *testing.T) {
	key := newTestHostKey(t)
	path := filepath.Join(t.TempDir(), "known_hosts")
	line := knownhosts.Line([]string{"example.com"}, key)
	if err := os.WriteFile(path, []byte(line+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	callback, err := KnownHostsCallback([]string{path})
	if err != nil {
		t.Fatal(err)
	}
	remote := &net.TCPAddr{IP: net.ParseIP("203.0.113.10"), Port: 22}
	if err := callback("example.com:22", remote, key); err != nil {
		t.Fatalf("known host key rejected: %v", err)
	}
	if err := callback("example.com:22", remote, newTestHostKey(t)); err == nil {
		t.Fatal("unknown host key was accepted")
	}
}

func TestKnownHostsCallbackRejectsMissingFile(t *testing.T) {
	if _, err := KnownHostsCallback([]string{filepath.Join(t.TempDir(), "missing")}); err == nil {
		t.Fatal("missing known_hosts file was accepted")
	}
	if _, err := KnownHostsCallback(nil); err == nil {
		t.Fatal("empty known_hosts list was accepted")
	}
}
