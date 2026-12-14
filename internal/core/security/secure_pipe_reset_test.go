package security

import (
	"bytes"
	"context"
	"testing"
	"time"
)

func TestResetSessionEmitsAFreshHandshake(t *testing.T) {
	ctx := context.Background()

	clientInner := newTestPipe()
	client := identityPipe(t, clientInner, "alice-key", RoleClient, PipeIdentity{UserID: "alice"})

	server1Inner := newTestPipe()
	server1 := identityPipe(t, server1Inner, "route-key", RoleServer, PipeIdentity{
		ResolvePassword: func(string) (string, error) { return "alice-key", nil },
	})
	if err := client.SendMessage(ctx, []byte("hello-1"), ""); err != nil {
		t.Fatalf("client send: %v", err)
	}
	frames := clientInner.sentMessages()
	clientInner.reset()
	for _, frame := range frames {
		server1Inner.push(frame)
	}
	if got, err := server1.ReceiveMessage(ctx); err != nil || !bytes.Equal(got, []byte("hello-1")) {
		t.Fatalf("server-1 receive = %q, %v", got, err)
	}

	if err := server1.SendMessage(ctx, []byte("ack-1"), ""); err != nil {
		t.Fatalf("server-1 send: %v", err)
	}
	for _, frame := range server1Inner.sentMessages() {
		clientInner.push(frame)
	}
	if _, err := client.ReceiveMessage(ctx); err != nil {
		t.Fatalf("client receive ack: %v", err)
	}
	if !client.handshakeAck.Load() {
		t.Fatal("client did not consider the first handshake acknowledged")
	}
	oldSalt := append([]byte(nil), client.sendState.Load().salt...)

	client.ResetSession()

	if client.handshakeAck.Load() {
		t.Fatal("ResetSession left handshakeAck set; the prelude would be skipped")
	}
	newSalt := client.sendState.Load().salt
	if bytes.Equal(newSalt, oldSalt) {
		t.Fatal("ResetSession reused the retired session salt")
	}

	if err := client.SendMessage(ctx, []byte("hello-2"), ""); err != nil {
		t.Fatalf("client send after reset: %v", err)
	}
	frames = clientInner.sentMessages()
	clientInner.reset()

	server2Inner := newTestPipe()
	server2 := identityPipe(t, server2Inner, "route-key", RoleServer, PipeIdentity{
		ResolvePassword: func(string) (string, error) { return "alice-key", nil },
	})
	for _, frame := range frames {
		server2Inner.push(frame)
	}
	got, err := server2.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("server-2 receive after peer change: %v", err)
	}
	if !bytes.Equal(got, []byte("hello-2")) {
		t.Fatalf("server-2 got %q, want hello-2", got)
	}
}

func TestResetSessionRecoversFromARequireHandshakeServer(t *testing.T) {
	ctx := context.Background()
	clientInner := newTestPipe()
	client := identityPipe(t, clientInner, "alice-key", RoleClient, PipeIdentity{UserID: "alice"})

	newServer := func() (*SecurePipe, *testPipe) {
		inner := newTestPipe()
		srv := identityPipe(t, inner, "", RoleServer, PipeIdentity{
			RequireHandshake: true,
			ResolvePassword:  func(userID string) (string, error) { return "alice-key", nil },
		})
		return srv, inner
	}

	server1, inner1 := newServer()
	if err := client.SendMessage(ctx, []byte("one"), ""); err != nil {
		t.Fatalf("client send: %v", err)
	}
	for _, frame := range clientInner.sentMessages() {
		inner1.push(frame)
	}
	clientInner.reset()
	if got, err := server1.ReceiveMessage(ctx); err != nil || !bytes.Equal(got, []byte("one")) {
		t.Fatalf("server-1 receive = %q, %v", got, err)
	}

	client.ResetSession()

	server2, inner2 := newServer()
	if err := client.SendMessage(ctx, []byte("two"), ""); err != nil {
		t.Fatalf("client send after reset: %v", err)
	}
	for _, frame := range clientInner.sentMessages() {
		inner2.push(frame)
	}
	clientInner.reset()

	got, err := server2.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("require-handshake server rejected the new session: %v", err)
	}
	if !bytes.Equal(got, []byte("two")) {
		t.Fatalf("server-2 got %q, want two", got)
	}
}

func TestStaleSessionFailsAgainstANewServer(t *testing.T) {
	ctx := context.Background()
	clientInner := newTestPipe()
	client := identityPipe(t, clientInner, "alice-key", RoleClient, PipeIdentity{UserID: "alice"})

	server1Inner := newTestPipe()
	server1 := identityPipe(t, server1Inner, "", RoleServer, PipeIdentity{
		RequireHandshake: true,
		ResolvePassword:  func(string) (string, error) { return "alice-key", nil },
	})
	if err := client.SendMessage(ctx, []byte("one"), ""); err != nil {
		t.Fatalf("client send: %v", err)
	}
	for _, frame := range clientInner.sentMessages() {
		server1Inner.push(frame)
	}
	clientInner.reset()
	if _, err := server1.ReceiveMessage(ctx); err != nil {
		t.Fatalf("server-1 receive: %v", err)
	}

	if err := client.SendMessage(ctx, []byte("two"), ""); err != nil {
		t.Fatalf("client send: %v", err)
	}
	frames := clientInner.sentMessages()
	clientInner.reset()

	server2Inner := newTestPipe()
	server2 := identityPipe(t, server2Inner, "", RoleServer, PipeIdentity{
		RequireHandshake: true,
		ResolvePassword:  func(string) (string, error) { return "alice-key", nil },
	})
	for _, frame := range frames {
		server2Inner.push(frame)
	}
	if _, err := server2.ReceiveMessage(ctx); err == nil {
		t.Fatal("a fresh server accepted a frame from the retired session")
	}
}

func TestResetSessionIgnoredWithoutClientIdentity(t *testing.T) {
	clientInner := newTestPipe()
	client := identityPipe(t, clientInner, "shared-key", RoleClient, PipeIdentity{})
	salt := append([]byte(nil), client.sendState.Load().salt...)

	client.ResetSession()

	if !bytes.Equal(client.sendState.Load().salt, salt) {
		t.Fatal("ResetSession churned a session that has no user handshake")
	}
	if client.ResetSessionIfHandshaken() {
		t.Fatal("ResetSessionIfHandshaken reported work for an identity-less pipe")
	}
}

func TestResetSessionRearmsHandshakeRetry(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clientInner := newTestPipe()
	client := identityPipe(t, clientInner, "alice-key", RoleClient, PipeIdentity{UserID: "alice"})
	if err := client.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = client.Stop(context.Background()) })

	client.handshakeAck.Store(true)
	client.handshakeAt.Store(time.Now().UnixNano())
	client.ResetSession()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(clientInner.sentMessages()) > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the restarted loop never retransmitted the prelude")
}
