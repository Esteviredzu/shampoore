package s3

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/retry"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type timingStore struct {
	*memStore

	mu     sync.Mutex
	times  []time.Time
	stallN int32
}

func (s *timingStore) ListObjects(ctx context.Context, bucket string, opts ListOptions) ([]ObjectMeta, error) {
	n := s.calls()
	s.mu.Lock()
	s.times = append(s.times, time.Now())
	s.mu.Unlock()
	if s.stallN != 0 && n > s.stallN {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.memStore.ListObjects(ctx, bucket, opts)
}

func (s *timingStore) calls() int32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return int32(len(s.times))
}

func (s *timingStore) snapshot() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]time.Time, len(s.times))
	copy(out, s.times)
	return out
}

func TestPollsImmediatelyAfterDataAndCapsIdlePoll(t *testing.T) {
	store := &timingStore{memStore: newMemStore("bucket")}
	cfg := testConfig("bucket")
	cfg.PollIntervalMs = 150
	cfg.FlushMs = 5
	pipe := testPipe(t, cfg, RoleServer, store)
	startPipe(t, pipe)

	waitUntil(t, 3*time.Second, "initial bucket list", func() bool {
		return len(store.snapshot()) >= 1
	})

	_, readPrefix := testPrefixes(cfg, RoleServer)
	store.Put(readPrefix+"msg_0001_fast", AppendBatchFrame(nil, []byte("hello")), time.Now())
	if got := receiveWithTimeout(t, pipe, 3*time.Second); string(got) != "hello" {
		t.Fatalf("delivered %q, want hello", got)
	}

	waitUntil(t, 300*time.Millisecond, "poll right after a delivery", func() bool {
		times := store.snapshot()
		if len(times) < 2 {
			return false
		}
		return times[len(times)-1].Sub(times[len(times)-2]) < 60*time.Millisecond
	})

	time.Sleep(600 * time.Millisecond)

	times := store.snapshot()
	if len(times) < 3 {
		t.Fatalf("poll loop made only %d list calls", len(times))
	}
	immediate := false
	var maxGap time.Duration
	for i := 1; i < len(times); i++ {
		gap := times[i].Sub(times[i-1])
		if gap < 60*time.Millisecond {
			immediate = true
		}
		if gap > maxGap {
			maxGap = gap
		}
	}
	if !immediate {
		t.Fatal("no poll ran immediately after data was delivered")
	}
	if maxGap > time.Duration(cfg.PollIntervalMs)*time.Millisecond+120*time.Millisecond {
		t.Fatalf("longest recent-idle poll gap = %s, want <= %d ms", maxGap, cfg.PollIntervalMs)
	}
}

func TestIdlePollBacksOffWithoutTraffic(t *testing.T) {
	prevQuiet := QuietPollAfter
	QuietPollAfter = 300 * time.Millisecond
	t.Cleanup(func() { QuietPollAfter = prevQuiet })

	store := &timingStore{memStore: newMemStore("bucket")}
	cfg := testConfig("bucket")
	cfg.PollIntervalMs = DefaultPollIntervalMs
	pipe := testPipe(t, cfg, RoleClient, store)
	startPipe(t, pipe)

	waitUntil(t, 3*time.Second, "initial bucket list", func() bool {
		return len(store.snapshot()) >= 1
	})

	time.Sleep(2*time.Second + 500*time.Millisecond)
	start := len(store.snapshot())
	time.Sleep(3 * time.Second)
	lists := len(store.snapshot()) - start

	if lists > 8 {
		t.Fatalf("idle pipe made %d list calls in 3s: idle poll backoff is not applied", lists)
	}
}

func TestPollSurvivesStalledRequests(t *testing.T) {
	store := &timingStore{memStore: newMemStore("bucket"), stallN: 2}
	cfg := testConfig("bucket")
	cfg.RequestTimeoutMs = 60
	pipe := testPipe(t, cfg, RoleClient, store)
	startPipe(t, pipe)

	waitUntil(t, 3*time.Second, "three list rounds", func() bool {
		return store.calls() >= 3
	})

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := pipe.ReceiveMessage(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ReceiveMessage = %v, want the caller's deadline", err)
	}
}

func TestDownloadSilenceResetsSession(t *testing.T) {
	prev := DownloadSilenceLimit
	DownloadSilenceLimit = 200 * time.Millisecond
	t.Cleanup(func() { DownloadSilenceLimit = prev })

	store := &timingStore{memStore: newMemStore("bucket"), stallN: 2}
	cfg := testConfig("bucket")
	cfg.RequestTimeoutMs = 60
	pipe := testPipe(t, cfg, RoleClient, store)
	startPipe(t, pipe)

	store.Put("default/s2c/msg_0001", AppendBatchFrame(nil, []byte("hello")), time.Now())

	if got := receiveWithTimeout(t, pipe, 2*time.Second); string(got) != "hello" {
		t.Fatalf("first message = %q", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	if _, err := pipe.ReceiveMessage(ctx); !errors.Is(err, transport.ErrPipeReset) {
		t.Fatalf("ReceiveMessage after silence = %v, want ErrPipeReset", err)
	}
}

func TestStartSkipsHistoryWithoutDownloadingIt(t *testing.T) {
	store := newMemStore("bucket")
	cfg := testConfig("bucket")
	pipe := testPipe(t, cfg, RoleServer, store)

	_, readPrefix := testPrefixes(cfg, RoleServer)
	stale := AppendBatchFrame(nil, []byte("stale"))
	for i := 0; i < 200; i++ {
		store.Put(readPrefix+"msg_"+padSeq(i), stale, time.Now().Add(-2*time.Hour))
	}

	start := time.Now()
	startPipe(t, pipe)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("pipe start took %s, want < 1s", elapsed)
	}

	time.Sleep(200 * time.Millisecond)
	if put, get, _, _, _ := store.Calls(); get != 0 {
		t.Fatalf("bucket history was downloaded on start-up: %d GET calls (puts %d)", get, put)
	}

	fresh := AppendBatchFrame(nil, []byte("hello"))
	store.Put(readPrefix+"msg_"+padSeq(999999), fresh, time.Now())

	if got := receiveWithTimeout(t, pipe, 3*time.Second); string(got) != "hello" {
		t.Fatalf("fresh message = %q, want hello", got)
	}

	waitUntil(t, 3*time.Second, "stale history cleanup", func() bool {
		return store.Count(readPrefix) == 0
	})
}

func TestStartDoesNotDeleteHistoryInline(t *testing.T) {
	store := &holdDeleteStore{memStore: newMemStore("bucket"), hold: make(chan struct{})}
	cfg := testConfig("bucket")
	cfg.FlushMs = 5
	pipe := testPipe(t, cfg, RoleClient, store)

	_, readPrefix := testPrefixes(cfg, RoleClient)
	for i := 0; i < 50; i++ {
		store.Put(readPrefix+"msg_"+padSeq(i), AppendBatchFrame(nil, []byte("stale")), time.Now().Add(-time.Hour))
	}

	start := time.Now()
	startPipe(t, pipe)
	elapsed := time.Since(start)
	close(store.hold)
	if elapsed > time.Second {
		t.Fatalf("pipe start took %s with 50 stale objects: history was deleted inline", elapsed)
	}
	if got := store.deleteCalls.Load(); got != 0 {
		t.Fatalf("start-up issued %d inline deletes", got)
	}
}

type holdDeleteStore struct {
	*memStore
	hold        chan struct{}
	deleteCalls atomic.Int32
}

func (s *holdDeleteStore) RemoveObjects(ctx context.Context, bucket string, keys []string) error {
	s.deleteCalls.Add(1)
	select {
	case <-s.hold:
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.memStore.RemoveObjects(ctx, bucket, keys)
}

type notifyStore struct {
	*memStore
	closeCalls atomic.Int32
}

func (s *notifyStore) CloseIdleConnections() { s.closeCalls.Add(1) }

func TestNotifyNetworkChangedWakesPollAndClosesIdle(t *testing.T) {
	store := &notifyStore{memStore: newMemStore("bucket")}
	cfg := testConfig("bucket")
	cfg.PollIntervalMs = 5000
	pipe := testPipe(t, cfg, RoleClient, store)
	startPipe(t, pipe)

	waitUntil(t, 2*time.Second, "first list", func() bool {
		_, _, list, _, _ := store.Calls()
		return list > 0
	})
	_, _, before, _, _ := store.Calls()

	pipe.NotifyNetworkChanged()

	waitUntil(t, 2*time.Second, "poll woken by the network change", func() bool {
		_, _, list, _, _ := store.Calls()
		return list > before
	})
	if store.closeCalls.Load() == 0 {
		t.Fatal("idle S3 connections were not closed on a network change")
	}
}

func TestBootstrapIsSerializedByTheRetryGate(t *testing.T) {
	compressRetryGate(t)

	var active, peak atomic.Int32
	gate := retry.New()
	gate.Engage()

	release := make(chan struct{})
	store := &gatedStore{memStore: newMemStore("bucket"), active: &active, peak: &peak, gate: release}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		cfg := testConfig("bucket")
		pipe := testPipe(t, cfg, RoleClient, store)
		pipe.retryKey = "s3/probe"
		pipe.SetRetryGate(gate)

		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = pipe.Start(ctx)
			stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer stopCancel()
			_ = pipe.Stop(stopCtx)
		}()
	}

	waitUntil(t, 3*time.Second, "a bootstrap", func() bool { return active.Load() > 0 })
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

type gatedStore struct {
	*memStore
	active *atomic.Int32
	peak   *atomic.Int32
	gate   chan struct{}
}

func (s *gatedStore) BucketExists(ctx context.Context, bucket string) (bool, error) {
	cur := s.active.Add(1)
	for {
		observed := s.peak.Load()
		if cur <= observed || s.peak.CompareAndSwap(observed, cur) {
			break
		}
	}
	select {
	case <-s.gate:
	case <-ctx.Done():
		s.active.Add(-1)
		return false, ctx.Err()
	}
	s.active.Add(-1)
	return s.memStore.BucketExists(ctx, bucket)
}

func compressRetryGate(t *testing.T) {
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

func TestFailedBootstrapReleasesTheSlot(t *testing.T) {
	compressRetryGate(t)

	gate := retry.New()
	gate.Engage()

	store := &failingBucketStore{memStore: newMemStore("bucket")}
	pipe := testPipe(t, testConfig("bucket"), RoleClient, store)
	pipe.retryKey = "s3/probe"
	pipe.SetRetryGate(gate)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := pipe.Start(ctx); err == nil {
		t.Fatal("a broken bucket check did not fail the start")
	}

	release, wait, err := gate.Acquire(context.Background(), "s3/other")
	if err != nil {
		t.Fatalf("acquire after a failed bootstrap: %v", err)
	}
	if wait > retry.BaseBackoff {
		t.Fatalf("the failed bootstrap parked the queue for %s", wait)
	}
	release(nil)
}

type failingBucketStore struct{ *memStore }

func (s *failingBucketStore) BucketExists(context.Context, string) (bool, error) {
	return false, errors.New("s3: bucket check failed")
}

func padSeq(n int) string {
	s := itoa(n)
	for len(s) < 20 {
		s = "0" + s
	}
	return s
}
