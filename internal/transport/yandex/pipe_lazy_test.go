package yandex

import (
	"context"
	"testing"
	"time"
)

func TestLazyPipeWaitsForBootstrap(t *testing.T) {
	pipe := NewYandexPipeLazy(func(ctx context.Context) (*BoardClient, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}, nil, PipeConfig{QueueSize: 16, SendBatch: 4, SendFlushMs: 10, DeleteBatch: 4, DeleteFlushMs: 10})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := pipe.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := pipe.SendMessage(context.Background(), []byte("buffered"), "key"); err != nil {
		t.Fatalf("SendMessage before bootstrap: %v", err)
	}
	select {
	case <-pipe.Ready():
		t.Fatal("lazy pipe became ready without a client")
	default:
	}
	select {
	case <-time.After(50 * time.Millisecond):
	}

	cancel()
}
