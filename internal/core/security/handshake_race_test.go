package security

import (
	"context"
	"errors"
	"testing"
	"time"
)

func newHandshakePair(t *testing.T, ctx context.Context) (*SecurePipe, *SecurePipe, *testPipe, *testPipe) {
	t.Helper()
	clientInner := newTestPipe()
	serverInner := newTestPipe()
	client, err := WrapClientPipe(clientInner, "user-key", "alice", noopLogger{})
	if err != nil {
		t.Fatalf("client wrap: %v", err)
	}
	server, err := WrapServerPipe(serverInner, ServerWrapOptions{
		Password:         "user-key",
		UserID:           "alice",
		ResolvePassword:  func(string) (string, error) { return "user-key", nil },
		RequireHandshake: true,
	}, noopLogger{})
	if err != nil {
		t.Fatalf("server wrap: %v", err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatalf("client start: %v", err)
	}
	if err := server.Start(ctx); err != nil {
		t.Fatalf("server start: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Stop(context.Background())
		_ = server.Stop(context.Background())
	})
	return client.(*SecurePipe), server.(*SecurePipe), clientInner, serverInner
}

func countPreludes(p *testPipe) int {
	n := 0
	for _, frame := range p.sentMessages() {
		if len(frame) >= 4 && string(frame[:4]) == "SPV3" {
			n++
		}
	}
	return n
}

func lastDataFrame(p *testPipe) []byte {
	messages := p.sentMessages()
	for i := len(messages) - 1; i >= 0; i-- {
		if len(messages[i]) >= 4 && string(messages[i][:4]) == "SPV2" {
			return messages[i]
		}
	}
	return nil
}

func TestRequireHandshakeServerSurvivesAFrameBeforeThePrelude(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, server, clientInner, serverInner := newHandshakePair(t, ctx)

	if err := client.SendMessage(ctx, []byte("first-frame"), ""); err != nil {
		t.Fatalf("client send: %v", err)
	}
	dataFrame := lastDataFrame(clientInner)
	if len(dataFrame) == 0 {
		t.Fatal("client produced no data frame")
	}
	waitFor(t, "SPV3 prelude", func() bool { return countPreludes(clientInner) > 0 })
	var prelude []byte
	for _, frame := range clientInner.sentMessages() {
		if len(frame) >= 4 && string(frame[:4]) == "SPV3" {
			prelude = frame
			break
		}
	}

	serverInner.push(dataFrame)
	recvCtx, recvCancel := context.WithTimeout(ctx, time.Second)
	_, err := server.ReceiveMessage(recvCtx)
	recvCancel()
	if err == nil {
		t.Fatal("server decrypted a frame that predates the prelude")
	}
	if !isHandshakePending(err) {
		t.Fatalf("pre-handshake frame produced a fatal error: %v", err)
	}

	serverInner.push(prelude)
	serverInner.push(dataFrame)
	recvCtx2, recvCancel2 := context.WithTimeout(ctx, 2*time.Second)
	defer recvCancel2()
	payload, err := server.ReceiveMessage(recvCtx2)
	if err != nil {
		t.Fatalf("server did not recover after the prelude: %v", err)
	}
	if string(payload) != "first-frame" {
		t.Fatalf("payload = %q", payload)
	}
}

func TestRecreatedServerSessionRediscoversTheClient(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	clientInner := newTestPipe()
	serverInner := newTestPipe()
	bridge := make(chan []byte, 128)
	clientInner.onSend = func(data []byte) {
		select {
		case bridge <- append([]byte(nil), data...):
		case <-ctx.Done():
		}
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case data := <-bridge:
				serverInner.push(data)
			}
		}
	}()

	client, err := WrapClientPipe(clientInner, "user-key", "alice", noopLogger{})
	if err != nil {
		t.Fatalf("client wrap: %v", err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatalf("client start: %v", err)
	}
	defer func() { _ = client.Stop(context.Background()) }()
	waitFor(t, "client prelude", func() bool { return countPreludes(clientInner) > 0 })

	for {
		select {
		case <-serverInner.recvCh:
			continue
		default:
		}
		break
	}

	server, err := WrapServerPipe(serverInner, ServerWrapOptions{
		Password:         "user-key",
		UserID:           "alice",
		ResolvePassword:  func(string) (string, error) { return "user-key", nil },
		RequireHandshake: true,
	}, noopLogger{})
	if err != nil {
		t.Fatalf("server wrap: %v", err)
	}
	if err := server.Start(ctx); err != nil {
		t.Fatalf("server start: %v", err)
	}
	defer func() { _ = server.Stop(context.Background()) }()

	waitFor(t, "prelude refresh after recreate", func() bool {
		select {
		case <-serverInner.recvCh:
			return countPreludes(clientInner) > 0
		default:
			return false
		}
	})

	received := make(chan struct {
		payload []byte
		err     error
	}, 1)
	go func() {
		payload, err := server.ReceiveMessage(ctx)
		received <- struct {
			payload []byte
			err     error
		}{payload, err}
	}()
	if err := client.SendMessage(ctx, []byte("after-recreate"), ""); err != nil {
		t.Fatalf("client send: %v", err)
	}

	deadline := time.After(5 * time.Second)
	for {
		select {
		case got := <-received:
			if got.err != nil {
				if isHandshakePending(got.err) {

					go func() {
						payload, err := server.ReceiveMessage(ctx)
						received <- struct {
							payload []byte
							err     error
						}{payload, err}
					}()
					_ = client.SendMessage(ctx, []byte("after-recreate"), "")
					continue
				}
				t.Fatalf("recreated session never recovered: %v", got.err)
			}
			if string(got.payload) != "after-recreate" {
				t.Fatalf("payload = %q", got.payload)
			}
			return
		case <-deadline:
			t.Fatal("recreated session never recovered")
		}
	}
}

func TestHandshakePreludeRefreshesAfterAck(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	clientInner := newTestPipe()
	client, err := WrapClientPipe(clientInner, "user-key", "alice", noopLogger{})
	if err != nil {
		t.Fatalf("client wrap: %v", err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatalf("client start: %v", err)
	}
	defer func() { _ = client.Stop(context.Background()) }()

	waitFor(t, "initial prelude", func() bool { return countPreludes(clientInner) > 0 })
	before := countPreludes(clientInner)

	pipe := client.(*SecurePipe)
	pipe.handshakeAck.Store(true)

	pipe.handshakeAt.Store(time.Now().Add(-handshakeRefreshInterval).UnixNano())

	if err := pipe.sendHandshake(ctx); err != nil {
		t.Fatalf("refresh prelude: %v", err)
	}
	if countPreludes(clientInner) <= before {
		t.Fatal("client never refreshed the prelude after an ack")
	}
}

func isHandshakePending(err error) bool {
	return errors.Is(err, ErrHandshakeRequired)
}
