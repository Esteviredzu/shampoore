package security

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/auth"
)

func identityPipe(t *testing.T, inner *testPipe, password, role string, identity PipeIdentity) *SecurePipe {
	t.Helper()
	p, err := NewSecurePipeWithIdentity(inner, password, role, noopLogger{}, identity)
	if err != nil {
		t.Fatalf("NewSecurePipeWithIdentity(%s): %v", role, err)
	}
	return p
}

func TestSecurePipeIdentityRoundTrip(t *testing.T) {
	ctx := context.Background()
	clientInner := newTestPipe()
	serverInner := newTestPipe()
	client := identityPipe(t, clientInner, "alice-key", RoleClient, PipeIdentity{UserID: "alice"})
	server := identityPipe(t, serverInner, "route-key", RoleServer, PipeIdentity{
		DefaultPassword: "route-key",
		ResolvePassword: func(userID string) (string, error) {
			if userID != "alice" {
				return "", fmt.Errorf("%w: %s", auth.ErrUserNotFound, userID)
			}
			return "alice-key", nil
		},
	})

	if err := client.SendMessage(ctx, []byte("hello"), ""); err != nil {
		t.Fatalf("client send: %v", err)
	}
	for _, frame := range clientInner.sentMessages() {
		serverInner.push(frame)
	}
	got, err := server.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("server receive: %v", err)
	}
	if !bytes.Equal(got, []byte("hello")) {
		t.Fatalf("server got %q", got)
	}

	if err := server.SendMessage(ctx, []byte("world"), ""); err != nil {
		t.Fatalf("server send: %v", err)
	}
	for _, frame := range serverInner.sentMessages() {
		clientInner.push(frame)
	}
	got, err = client.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("client receive: %v", err)
	}
	if !bytes.Equal(got, []byte("world")) {
		t.Fatalf("client got %q", got)
	}
}

func TestSecurePipeIdentityRejectsWrongKey(t *testing.T) {
	ctx := context.Background()
	clientInner := newTestPipe()
	serverInner := newTestPipe()
	client := identityPipe(t, clientInner, "bob-key", RoleClient, PipeIdentity{UserID: "alice"})
	server := identityPipe(t, serverInner, "", RoleServer, PipeIdentity{
		ResolvePassword: func(string) (string, error) { return "alice-key", nil },
	})

	if err := client.SendMessage(ctx, []byte("data"), ""); err != nil {
		t.Fatalf("client send: %v", err)
	}
	serverInner.push(clientInner.sentMessages()[0])
	if _, err := server.ReceiveMessage(ctx); !errors.Is(err, ErrAuthentication) {
		t.Fatalf("wrong key error = %v, want ErrAuthentication", err)
	}
}

func TestSecurePipeIdentityRejectsUnknownUser(t *testing.T) {
	ctx := context.Background()
	clientInner := newTestPipe()
	serverInner := newTestPipe()
	client := identityPipe(t, clientInner, "alice-key", RoleClient, PipeIdentity{UserID: "alice"})
	server := identityPipe(t, serverInner, "", RoleServer, PipeIdentity{
		ResolvePassword: func(userID string) (string, error) {
			return "", fmt.Errorf("%w: %s", auth.ErrUserNotFound, userID)
		},
	})

	if err := client.SendMessage(ctx, []byte("data"), ""); err != nil {
		t.Fatalf("client send: %v", err)
	}
	serverInner.push(clientInner.sentMessages()[0])
	if _, err := server.ReceiveMessage(ctx); !errors.Is(err, auth.ErrUserNotFound) {
		t.Fatalf("unknown user error = %v, want ErrUserNotFound", err)
	}
}

func TestSecurePipeIdentityRejectsUnexpectedUser(t *testing.T) {
	ctx := context.Background()
	clientInner := newTestPipe()
	serverInner := newTestPipe()
	client := identityPipe(t, clientInner, "bob-key", RoleClient, PipeIdentity{UserID: "bob"})
	server := identityPipe(t, serverInner, "bob-key", RoleServer, PipeIdentity{UserID: "alice"})

	if err := client.SendMessage(ctx, []byte("data"), ""); err != nil {
		t.Fatalf("client send: %v", err)
	}
	serverInner.push(clientInner.sentMessages()[0])
	if _, err := server.ReceiveMessage(ctx); !errors.Is(err, ErrAuthentication) {
		t.Fatalf("unexpected user error = %v, want ErrAuthentication", err)
	}
}

func TestSecurePipeIdentityLegacyFallback(t *testing.T) {
	ctx := context.Background()
	clientInner := newTestPipe()
	serverInner := newTestPipe()
	client := mustSecurePipe(t, clientInner, "route-key", RoleClient)
	server := identityPipe(t, serverInner, "", RoleServer, PipeIdentity{
		DefaultPassword: "route-key",
		ResolvePassword: func(string) (string, error) { return "", nil },
	})

	if err := client.SendMessage(ctx, []byte("legacy"), ""); err != nil {
		t.Fatalf("client send: %v", err)
	}
	serverInner.push(clientInner.sentMessages()[0])
	got, err := server.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("legacy server receive: %v", err)
	}
	if !bytes.Equal(got, []byte("legacy")) {
		t.Fatalf("legacy server got %q", got)
	}
}
