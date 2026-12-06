package silo

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
)

type notifyStore struct {
	*fakeStore
	closeCalls atomic.Int32
	listCalls  atomic.Int32
}

func (s *notifyStore) CloseIdleConnections() { s.closeCalls.Add(1) }

func (s *notifyStore) ListObjects(ctx context.Context, bucket string, opts minio.ListObjectsOptions) <-chan minio.ObjectInfo {
	s.listCalls.Add(1)
	return s.fakeStore.ListObjects(ctx, bucket, opts)
}

func TestNotifyNetworkChangedWakesPollAndClosesIdle(t *testing.T) {
	store := &notifyStore{fakeStore: newFakeStore("bucket")}
	cfg := testPipeConfig()
	cfg.PollIntervalMs = 5000
	pipe, err := newPipeWithStore(&cfg, "client", testLogger{}, store)
	if err != nil {
		t.Fatalf("new pipe: %v", err)
	}
	if err := pipe.Start(context.Background()); err != nil {
		t.Fatalf("start pipe: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = pipe.Stop(stopCtx)
	})

	deadline := time.Now().Add(2 * time.Second)
	for store.listCalls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	before := store.listCalls.Load()
	if before == 0 {
		t.Fatal("poll loop never listed objects")
	}

	pipe.NotifyNetworkChanged()

	deadline = time.Now().Add(1 * time.Second)
	for store.listCalls.Load() <= before && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if store.listCalls.Load() <= before {
		t.Fatalf("poll was not woken by the network change (%d -> %d)",
			before, store.listCalls.Load())
	}
	if store.closeCalls.Load() == 0 {
		t.Fatal("idle S3 connections were not closed on a network change")
	}
}
