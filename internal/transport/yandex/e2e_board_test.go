package yandex

import (
	"context"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/core/reliability"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/testutil/yandexboard"
)

func newTestPipe(t *testing.T, ctx context.Context, logger logging.ContextLogger) *YandexPipe {
	t.Helper()
	creds, err := Bootstrap(ctx, testBoardHash, "")
	if err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	client := NewBoardClient(logger, creds, BoardConfig{QueueSize: 1024})
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect board client: %v", err)
	}
	pipe := NewYandexPipe(client, logger, PipeConfig{
		QueueSize:     1024,
		SendBatch:     16,
		SendFlushMs:   20,
		DeleteEnabled: false,
		StatsEnabled:  false,
	})
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = pipe.Stop(stopCtx)
	})
	return pipe
}

func receiveWithin(t *testing.T, ctx context.Context, sess *reliability.ReliableSession, want string) {
	t.Helper()
	recvCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	data, err := sess.Receive(recvCtx)
	if err != nil {
		t.Fatalf("receive: %v", err)
	}
	if string(data) != want {
		t.Fatalf("received %q, want %q", data, want)
	}
}

func TestYandexBoardTwoWayE2E(t *testing.T) {
	board := yandexboard.New(t)
	board.Install(SetEndpointsForTest)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	logger := logging.New("yandex-board-e2e", false)
	clientPipe := newTestPipe(t, ctx, logger)
	serverPipe := newTestPipe(t, ctx, logger)

	registry := auth.NewRegistry()
	if err := registry.Replace([]auth.UserSpec{{
		UserID:             "alice",
		Enabled:            true,
		EncryptionPassword: "alice-key",
	}}); err != nil {
		t.Fatalf("registry: %v", err)
	}

	serverSess, err := reliability.NewReliableSession(serverPipe, logger, reliability.Config{
		Window:             32,
		ChunkSize:          4000,
		AckBatchMs:         5,
		EncryptionPassword: "exit-key",
		Role:               "server",
		PasswordResolver:   auth.NewRegistryPasswordResolver(registry, "exit-key"),
	})
	if err != nil {
		t.Fatalf("server reliable session: %v", err)
	}
	clientSess, err := reliability.NewReliableSession(clientPipe, logger, reliability.Config{
		Window:             32,
		ChunkSize:          4000,
		AckBatchMs:         5,
		EncryptionPassword: "alice-key",
		Role:               "client",
		UserID:             "alice",
	})
	if err != nil {
		t.Fatalf("client reliable session: %v", err)
	}
	if err := serverSess.Start(ctx); err != nil {
		t.Fatalf("start server session: %v", err)
	}
	defer func() { _ = serverSess.Stop(context.Background()) }()
	if err := clientSess.Start(ctx); err != nil {
		t.Fatalf("start client session: %v", err)
	}
	defer func() { _ = clientSess.Stop(context.Background()) }()

	if err := clientSess.Send(ctx, []byte("client-payload")); err != nil {
		t.Fatalf("client send: %v", err)
	}
	receiveWithin(t, ctx, serverSess, "client-payload")

	if err := serverSess.Send(ctx, []byte("server-payload")); err != nil {
		t.Fatalf("server send: %v", err)
	}
	receiveWithin(t, ctx, clientSess, "server-payload")
}

func TestYandexPipeRebroadcastsRetransmit(t *testing.T) {
	board := yandexboard.New(t)
	board.Install(SetEndpointsForTest)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	logger := logging.New("yandex-retransmit-e2e", false)
	sender := newTestPipe(t, ctx, logger)
	receiver := newTestPipe(t, ctx, logger)
	if err := sender.Start(ctx); err != nil {
		t.Fatalf("start sender: %v", err)
	}
	if err := receiver.Start(ctx); err != nil {
		t.Fatalf("start receiver: %v", err)
	}

	for i := 0; i < 2; i++ {
		if err := sender.SendMessage(ctx, []byte("same-payload"), "d:session:1:0"); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
		recvCtx, recvCancel := context.WithTimeout(ctx, 10*time.Second)
		data, err := receiver.ReceiveMessage(recvCtx)
		recvCancel()
		if err != nil {
			t.Fatalf("receive %d: %v", i, err)
		}
		if string(data) != "same-payload" {
			t.Fatalf("receive %d = %q", i, data)
		}
		time.Sleep(30 * time.Millisecond)
	}
}

func TestYandexBoardNamespaceKeyIsolation(t *testing.T) {
	board := yandexboard.New(t)
	board.Install(SetEndpointsForTest)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	logger := logging.New("yandex-namespace-e2e", false)
	senderPipe := newTestPipe(t, ctx, logger)
	samePipe := newTestPipe(t, ctx, logger)
	otherPipe := newTestPipe(t, ctx, logger)

	registry := auth.NewRegistry()
	if err := registry.Replace([]auth.UserSpec{{
		UserID:             "alice",
		Enabled:            true,
		EncryptionPassword: "alice-key",
	}}); err != nil {
		t.Fatalf("registry: %v", err)
	}

	clientSess, err := reliability.NewReliableSession(senderPipe, logger, reliability.Config{
		Window:             32,
		ChunkSize:          4000,
		AckBatchMs:         5,
		EncryptionPassword: namespacePassword("route-1", "alice-key"),
		Role:               "client",
		UserID:             "alice",
	})
	if err != nil {
		t.Fatalf("client session: %v", err)
	}
	newServerSession := func(pipe *YandexPipe, namespace string) *reliability.ReliableSession {
		t.Helper()
		base := auth.NewRegistryPasswordResolver(registry, "exit-key")
		sess, err := reliability.NewReliableSession(pipe, logger, reliability.Config{
			Window:             32,
			ChunkSize:          4000,
			AckBatchMs:         5,
			EncryptionPassword: namespacePassword(namespace, "exit-key"),
			Role:               "server",
			PasswordResolver:   namespacePasswordResolver(namespace, base),
		})
		if err != nil {
			t.Fatalf("%s server session: %v", namespace, err)
		}
		return sess
	}
	sameSess := newServerSession(samePipe, "route-1")
	otherSess := newServerSession(otherPipe, "route-2-1")
	for name, sess := range map[string]*reliability.ReliableSession{
		"client": clientSess,
		"same":   sameSess,
		"other":  otherSess,
	} {
		if err := sess.Start(ctx); err != nil {
			t.Fatalf("start %s session: %v", name, err)
		}
		defer func(sess *reliability.ReliableSession) { _ = sess.Stop(context.Background()) }(sess)
	}

	if err := clientSess.Send(ctx, []byte("isolated")); err != nil {
		t.Fatalf("send: %v", err)
	}
	receiveWithin(t, ctx, sameSess, "isolated")

	badCtx, badCancel := context.WithTimeout(ctx, 400*time.Millisecond)
	defer badCancel()
	if data, err := otherSess.Receive(badCtx); err == nil {
		t.Fatalf("foreign namespace received %q", data)
	}
}
