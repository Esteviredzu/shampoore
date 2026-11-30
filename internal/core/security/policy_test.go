package security

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWrapClientPipeRequiresKeyForUserIdentity(t *testing.T) {
	if _, err := WrapClientPipe(newTestPipe(), "", "alice", noopLogger{}); !errors.Is(err, ErrClientKeyRequired) {
		t.Fatalf("WrapClientPipe(user without key) err = %v, want ErrClientKeyRequired", err)
	}
	inner := newTestPipe()
	pipe, err := WrapClientPipe(inner, "", "", noopLogger{})
	if err != nil {
		t.Fatalf("WrapClientPipe(legacy plaintext): %v", err)
	}
	if pipe != inner {
		t.Fatal("legacy plaintext pipe must be returned unchanged")
	}
}

func TestProductionWrappersDoNotSetLegacyFallback(t *testing.T) {
	client, err := WrapClientPipe(newTestPipe(), "user-key", "alice", noopLogger{})
	if err != nil {
		t.Fatal(err)
	}
	clientPipe, ok := client.(*SecurePipe)
	if !ok {
		t.Fatalf("client wrapper = %T, want *SecurePipe", client)
	}
	if clientPipe.identity.DefaultPassword != "" {
		t.Fatalf("client wrapper set DefaultPassword=%q", clientPipe.identity.DefaultPassword)
	}

	server, err := WrapServerPipe(newTestPipe(), ServerWrapOptions{Password: "user-key"}, noopLogger{})
	if err != nil {
		t.Fatal(err)
	}
	serverPipe, ok := server.(*SecurePipe)
	if !ok {
		t.Fatalf("server wrapper = %T, want *SecurePipe", server)
	}
	if serverPipe.identity.DefaultPassword != "" {
		t.Fatalf("server wrapper set DefaultPassword=%q", serverPipe.identity.DefaultPassword)
	}
}

func TestRequireHandshakeServerNeverSendsBeforeSPV3(t *testing.T) {
	ctx := context.Background()
	inner := newTestPipe()
	server, err := NewSecurePipeWithIdentity(inner, "user-key", RoleServer, noopLogger{}, PipeIdentity{
		RequireHandshake: true,
		ResolvePassword: func(string) (string, error) {
			return "user-key", nil
		},
	})
	if err != nil {
		t.Fatalf("NewSecurePipeWithIdentity: %v", err)
	}
	inner.push([]byte("TUN1 plaintext frame from an unwrapped client"))

	if _, err := server.ReceiveMessage(ctx); !errors.Is(err, ErrHandshakeRequired) {
		t.Fatalf("ReceiveMessage err = %v, want ErrHandshakeRequired", err)
	}
	if sent := inner.sentMessages(); len(sent) != 0 {
		t.Fatalf("server sent %d frame(s) before SPV3: %x", len(sent), sent)
	}
}

func TestWrapServerPipeRequiresResolverForHandshake(t *testing.T) {
	if _, err := WrapServerPipe(newTestPipe(), ServerWrapOptions{
		Password:         "fallback",
		RequireHandshake: true,
	}, noopLogger{}); err == nil {
		t.Fatal("WrapServerPipe accepted RequireHandshake without a password resolver")
	}
}

func TestRequireHandshakeServerAcceptsSPV3AndAnswersSPV2(t *testing.T) {
	ctx := context.Background()
	clientInner := newTestPipe()
	serverInner := newTestPipe()
	client, err := WrapClientPipe(clientInner, "user-key", "alice", noopLogger{})
	if err != nil {
		t.Fatalf("WrapClientPipe: %v", err)
	}
	server, err := WrapServerPipe(serverInner, ServerWrapOptions{
		Password:         "user-key",
		UserID:           "alice",
		ResolvePassword:  func(string) (string, error) { return "user-key", nil },
		RequireHandshake: true,
	}, noopLogger{})
	if err != nil {
		t.Fatalf("WrapServerPipe: %v", err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatalf("client start: %v", err)
	}
	defer func() { _ = client.Stop(context.Background()) }()

	if err := server.Start(ctx); err != nil {
		t.Fatalf("server start: %v", err)
	}
	defer func() { _ = server.Stop(context.Background()) }()

	var preludes [][]byte
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		preludes = clientInner.sentMessages()
		if len(preludes) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(preludes) == 0 {
		t.Fatal("client did not send the SPV3 prelude")
	}
	recvCtx, cancelRecv := context.WithCancel(ctx)
	defer cancelRecv()
	go func() {
		_, _ = server.ReceiveMessage(recvCtx)
	}()
	serverInner.push(preludes[0])
	if err := server.SendMessage(ctx, []byte("server-payload"), ""); err != nil {
		t.Fatalf("server send: %v", err)
	}
	frames := serverInner.sentMessages()
	if len(frames) == 0 {
		t.Fatal("server did not send a data frame")
	}
	if len(frames[len(frames)-1]) < 4 || string(frames[len(frames)-1][:4]) != string(secureMagic[:]) {
		t.Fatalf("server data frame magic = %x, want %s", frames[len(frames)-1][:4], secureMagic)
	}
}
