package silo

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"

	"github.com/Esteviredzu/shampoore/internal/retry"
)

func compressBootstrapGate(t *testing.T) {
	t.Helper()
	prevStep, prevMin, prevMax := retry.SlotStep, retry.SlotJitterMin, retry.SlotJitterMax
	prevBase, prevMaxBackoff := retry.BaseBackoff, retry.MaxBackoff
	retry.SlotStep = 2 * time.Millisecond
	retry.SlotJitterMin = 0
	retry.SlotJitterMax = time.Millisecond
	retry.BaseBackoff = 5 * time.Millisecond
	retry.MaxBackoff = 20 * time.Millisecond
	t.Cleanup(func() {
		retry.SlotStep, retry.SlotJitterMin, retry.SlotJitterMax = prevStep, prevMin, prevMax
		retry.BaseBackoff, retry.MaxBackoff = prevBase, prevMaxBackoff
	})
}

type countingStore struct {
	*fakeStore

	active *atomic.Int32
	peak   *atomic.Int32
	gate   chan struct{}
}

func newCountingStore(active, peak *atomic.Int32, gate chan struct{}) *countingStore {
	return &countingStore{
		fakeStore: newFakeStore("shared-bucket"),
		active:    active,
		peak:      peak,
		gate:      gate,
	}
}

func (s *countingStore) BucketExists(ctx context.Context, bucket string) (bool, error) {
	cur := s.active.Add(1)
	for {
		observed := s.peak.Load()
		if cur <= observed || s.peak.CompareAndSwap(observed, cur) {
			break
		}
	}
	if s.gate != nil {
		select {
		case <-s.gate:
		case <-ctx.Done():
			s.active.Add(-1)
			return false, ctx.Err()
		}
	}
	s.active.Add(-1)
	return s.fakeStore.BucketExists(ctx, bucket)
}

func (s *countingStore) MakeBucket(ctx context.Context, bucket string, opts minio.MakeBucketOptions) error {
	return s.fakeStore.MakeBucket(ctx, bucket, opts)
}

func TestBootstrapIsSerializedByTheRetryGate(t *testing.T) {
	compressBootstrapGate(t)

	var active, peak atomic.Int32
	gate := retry.New()
	gate.Engage()

	release := make(chan struct{})
	store := newCountingStore(&active, &peak, release)

	pipes := make([]*Pipe, 2)
	for i := range pipes {
		cfg := testSiloConfig("shared-bucket", "")
		pipe, err := newPipeWithStore(&cfg, "client", testLogger{}, store)
		if err != nil {
			t.Fatalf("pipe %d: %v", i, err)
		}
		pipe.retryKey = "silo/probe"
		pipe.SetRetryGate(gate)
		pipes[i] = pipe
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	for _, pipe := range pipes {
		pipe := pipe
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = pipe.Start(ctx)
		}()
	}

	deadline := time.Now().Add(3 * time.Second)
	for active.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if active.Load() == 0 {
		t.Fatal("no bootstrap ran")
	}
	time.Sleep(30 * time.Millisecond)
	if got := active.Load(); got != 1 {
		close(release)
		wg.Wait()
		t.Fatalf("%d bootstraps ran concurrently, want 1", got)
	}

	close(release)
	wg.Wait()

	if peak.Load() != 1 {
		t.Fatalf("peak concurrent bootstraps = %d, want 1", peak.Load())
	}
}

func TestFailedBootstrapReleasesTheSlot(t *testing.T) {
	compressBootstrapGate(t)

	gate := retry.New()
	gate.Engage()

	cfg := testSiloConfig("shared-bucket", "")
	pipe, err := newPipeWithStore(&cfg, "client", testLogger{}, &failingBucketStore{fakeStore: newFakeStore("shared-bucket")})
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	pipe.retryKey = "silo/probe"
	pipe.SetRetryGate(gate)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := pipe.Start(ctx); err == nil {
		t.Fatal("a broken bucket check did not fail the start")
	}

	release, wait, err := gate.Acquire(context.Background(), "silo/other")
	if err != nil {
		t.Fatalf("acquire after a failed bootstrap: %v", err)
	}
	if wait > retry.BaseBackoff {
		t.Fatalf("the failed bootstrap parked the queue for %s", wait)
	}
	release(nil)
}

type failingBucketStore struct {
	*fakeStore
}

func (s *failingBucketStore) BucketExists(context.Context, string) (bool, error) {
	return false, errors.New("silo: bucket check failed")
}
