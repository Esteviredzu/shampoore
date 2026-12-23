package s3

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/transport"
)

func TestParseBatchPreservesMessageBoundaries(t *testing.T) {
	payloads := [][]byte{
		[]byte("a"),
		bytes.Repeat([]byte("b"), 7),
		bytes.Repeat([]byte("c"), 8),
		bytes.Repeat([]byte("d"), 100),
	}
	var batch []byte
	for _, payload := range payloads {
		batch = AppendBatchFrame(batch, payload)
	}

	messages, err := ParseBatch(batch, 1024)
	if err != nil {
		t.Fatalf("parse batch: %v", err)
	}
	if len(messages) != len(payloads) {
		t.Fatalf("parsed %d messages, want %d", len(messages), len(payloads))
	}
	for i := range payloads {
		if !bytes.Equal(messages[i], payloads[i]) {
			t.Fatalf("message %d = %d bytes, want %d", i, len(messages[i]), len(payloads[i]))
		}
	}
}

func TestParseBatchRejectsEmptyTruncatedAndOversized(t *testing.T) {
	if _, err := ParseBatch(nil, 1024); !errors.Is(err, ErrBatchIncomplete) {
		t.Fatalf("empty object error = %v, want incomplete", err)
	}

	zeroLen := AppendBatchFrame(nil, nil)
	if _, err := ParseBatch(zeroLen, 1024); !errors.Is(err, ErrBatchCorrupt) {
		t.Fatalf("zero-length message error = %v, want corrupt", err)
	}

	truncated := []byte{0, 0, 0, 5, 'h', 'i'}
	if _, err := ParseBatch(truncated, 1024); !errors.Is(err, ErrBatchIncomplete) {
		t.Fatalf("truncated message error = %v, want incomplete", err)
	}

	trailing := append(AppendBatchFrame(nil, []byte("ok")), 0, 0)
	if _, err := ParseBatch(trailing, 1024); !errors.Is(err, ErrBatchIncomplete) {
		t.Fatalf("trailing bytes error = %v, want incomplete", err)
	}

	oversized := AppendBatchFrame(nil, bytes.Repeat([]byte("x"), 64))
	if _, err := ParseBatch(oversized, 32); !errors.Is(err, ErrBatchCorrupt) {
		t.Fatalf("oversized message error = %v, want corrupt", err)
	}
}

func TestFetchOneDefersIncompleteBatch(t *testing.T) {
	store := newMemStore("shared-bucket")
	cfg := testConfig("shared-bucket")
	cfg.UserID = "alice"
	pipe := testPipe(t, cfg, RoleServer, store)

	key := "default/users/alice/c2s/msg_0001"
	complete := AppendBatchFrame(nil, []byte("hello"))
	preallocated := append(append([]byte(nil), complete...), make([]byte, 8)...)
	store.Put(key, preallocated, time.Now())

	res := pipe.fetchOne(context.Background(), listedObject{key: key, size: int64(len(preallocated)), modified: time.Now()})
	if res.err == nil {
		t.Fatal("incomplete batch was reported as delivered")
	}
	if !errors.Is(res.err, ErrBatchIncomplete) && !errors.Is(res.err, ErrBatchCorrupt) {
		t.Fatalf("incomplete batch error = %v", res.err)
	}

	store.Put(key, complete, time.Now())
	res = pipe.fetchOne(context.Background(), listedObject{key: key, size: int64(len(complete)), modified: time.Now()})
	if res.err != nil {
		t.Fatalf("complete batch error = %v", res.err)
	}
	if len(res.msgs) != 1 || !bytes.Equal(res.msgs[0], []byte("hello")) {
		t.Fatalf("delivered %v, want [hello]", res.msgs)
	}
}

func TestListedButNotVisibleObjectDoesNotAdvanceCursor(t *testing.T) {
	store := newMemStore("shared-bucket")
	cfg := testConfig("shared-bucket")
	pipe := testPipe(t, cfg, RoleClient, store)
	startPipe(t, pipe)

	key := "default/s2c/msg_listed_but_missing"
	store.Put(key, AppendBatchFrame(nil, []byte("late")), time.Now())

	store.Delete(key)

	store.Put(key, nil, time.Now())
	store.Delete(key)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if _, err := pipe.ReceiveMessage(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ReceiveMessage = %v, want the caller's deadline", err)
	}
	pipe.headMu.Lock()
	head := pipe.lastKey
	pipe.headMu.Unlock()
	if head != "" {
		t.Fatalf("cursor advanced past an unreadable object: %q", head)
	}

	store.Put(key, AppendBatchFrame(nil, []byte("late")), time.Now())
	if got := receiveWithTimeout(t, pipe, 5*time.Second); !bytes.Equal(got, []byte("late")) {
		t.Fatalf("late object delivered %q", got)
	}
	pipe.headMu.Lock()
	head = pipe.lastKey
	pipe.headMu.Unlock()
	if head != key {
		t.Fatalf("cursor = %q, want %q", head, key)
	}
}

func TestMissingObjectStepsOverAfterGrace(t *testing.T) {
	prevGrace := IncompleteBatchGrace
	prevTries := IncompleteBatchMaxTries
	IncompleteBatchGrace = 10 * time.Millisecond
	IncompleteBatchMaxTries = 1
	t.Cleanup(func() {
		IncompleteBatchGrace = prevGrace
		IncompleteBatchMaxTries = prevTries
	})

	store := newMemStore("shared-bucket")
	cfg := testConfig("shared-bucket")
	pipe := testPipe(t, cfg, RoleClient, store)

	obj := listedObject{key: "default/s2c/msg_gone", size: 10, modified: time.Now().Add(-time.Hour)}
	if !pipe.deferMissing(obj) {
		t.Fatal("grace period did not expire for an unreadable object")
	}
}

func TestWriterCoalescesFramesIntoOneObject(t *testing.T) {
	store := newMemStore("shared-bucket")
	cfg := testConfig("shared-bucket")
	cfg.MinFileSizeKB = 1
	cfg.MaxFileSizeKB = 64
	cfg.UploadWorkers = 2
	profile := testProfile()
	profile.MinObjectKB = 64
	profile.MaxObjectKB = 64
	profile.ASAPFlush = false
	profile.BatchWindowMs = 40
	cfg.MinFileSizeKB = 64
	cfg.MaxFileSizeKB = 64

	write, read := testPrefixes(cfg, RoleClient)
	pipe, err := New(Options{
		Config: cfg, Profile: profile, Role: RoleClient,
		WritePrefix: write, ReadPrefix: read, Logger: testLogger{}, Store: store,
	})
	if err != nil {
		t.Fatalf("new pipe: %v", err)
	}
	startPipe(t, pipe)

	ctx := context.Background()
	for i := 0; i < 5; i++ {
		if err := pipe.SendMessage(ctx, []byte("frame"), ""); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}

	waitUntil(t, 3*time.Second, "object upload", func() bool {
		return store.HasPrefix("default/c2s/")
	})
	keys := store.Keys("default/c2s/")
	if len(keys) != 1 {
		t.Fatalf("frames were not coalesced: %d objects", len(keys))
	}
	body, _ := store.Object(keys[0])
	msgs, err := ParseBatch(body, MaxBatchMessageSize)
	if err != nil {
		t.Fatalf("parse uploaded object: %v", err)
	}
	if len(msgs) != 5 {
		t.Fatalf("uploaded object holds %d frames, want 5", len(msgs))
	}
}

func TestUploadFailureFailsSession(t *testing.T) {
	store := newMemStore("shared-bucket")
	store.SetPutErr(errors.New("boom"))
	cfg := testConfig("shared-bucket")
	pipe := testPipe(t, cfg, RoleClient, store)
	startPipe(t, pipe)

	ctx := context.Background()

	_ = pipe.SendMessage(ctx, []byte("payload"), "")

	deadline := time.Now().Add(2 * time.Second)
	for {
		recvCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		_, err := pipe.ReceiveMessage(recvCtx)
		cancel()
		if errors.Is(err, transport.ErrPipeReset) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("a failed PUT did not fail the session (last error %v)", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestSendNeverBlocksOnAFullQueueForever(t *testing.T) {
	store := newMemStore("shared-bucket")
	hold := make(chan struct{})
	store.SetHold(hold)
	cfg := testConfig("shared-bucket")
	pipe := testPipe(t, cfg, RoleClient, store)
	startPipe(t, pipe)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	payload := make([]byte, 512)
	for {
		if err := pipe.SendMessage(ctx, payload, ""); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				close(hold)
				return
			}
			t.Fatalf("send: %v", err)
		}
		if ctx.Err() != nil {
			close(hold)
			t.Fatalf("SendMessage never applied backpressure (last error %v)", ctx.Err())
		}
	}
}

func TestSendUnblocksOnStop(t *testing.T) {
	store := newMemStore("shared-bucket")
	pipe := testPipe(t, testConfig("shared-bucket"), RoleClient, store)
	startPipe(t, pipe)

	done := make(chan error, 1)
	go func() { done <- pipe.SendMessage(context.Background(), []byte("payload"), "") }()
	time.Sleep(10 * time.Millisecond)

	stopCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = pipe.Stop(stopCtx)

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("SendMessage stayed blocked after the pipe was stopped")
	}
}

func TestBatchDeleteUsesOneBatchCall(t *testing.T) {
	store := newMemStore("shared-bucket")
	cfg := testConfig("shared-bucket")
	cfg.DeleteBatch = 100
	cfg.DeleteFlushMs = 10
	pipe := testPipe(t, cfg, RoleServer, store)

	keys := []string{"default/c2s/msg_1", "default/c2s/msg_2", "default/c2s/msg_3"}
	for _, key := range keys {
		store.Put(key, AppendBatchFrame(nil, []byte("x")), time.Now())
		pipe.scheduleDelete(key)
	}
	pipe.flushDeletes(context.Background())

	if store.HasPrefix("default/c2s/") {
		t.Fatalf("batch delete left objects behind: %v", store.Keys("default/c2s/"))
	}
	if rem := store.Removed(); len(rem) != len(keys) {
		t.Fatalf("removed %d keys, want %d", len(rem), len(keys))
	}
}

func TestSweepEnforcesObjectTTL(t *testing.T) {
	store := newMemStore("shared-bucket")
	cfg := testConfig("shared-bucket")
	cfg.ObjectTTLSeconds = 1
	cfg.SweepIntervalMs = 10
	pipe := testPipe(t, cfg, RoleServer, store)

	old := "default/s2c/msg_old"
	fresh := "default/s2c/msg_fresh"
	store.Put(old, AppendBatchFrame(nil, []byte("old")), time.Now().Add(-time.Hour))
	store.Put(fresh, AppendBatchFrame(nil, []byte("fresh")), time.Now())

	pipe.sweepOnce(context.Background())
	pipe.flushDeletes(context.Background())

	if store.Has(old) {
		t.Fatal("expired object was not swept")
	}
	if !store.Has(fresh) {
		t.Fatal("fresh object was swept")
	}
}

func TestSweepEnforcesBucketQuota(t *testing.T) {
	store := newMemStore("shared-bucket")
	cfg := testConfig("shared-bucket")
	cfg.MaxBucketMB = 1
	pipe := testPipe(t, cfg, RoleServer, store)

	body := make([]byte, 400<<10)
	for _, key := range []string{"default/s2c/msg_a", "default/s2c/msg_b", "default/s2c/msg_c"} {
		store.Put(key, body, time.Now().Add(-time.Hour))
	}
	pipe.sweepOnce(context.Background())
	pipe.flushDeletes(context.Background())

	if got := store.TotalBytes("default/s2c/"); got > int64(cfg.MaxBucketMB)<<20 {
		t.Fatalf("bucket still holds %d bytes, quota is %d MiB", got, cfg.MaxBucketMB)
	}
}

func TestSweepNeverDeletesAnInFlightUpload(t *testing.T) {
	store := newMemStore("shared-bucket")
	cfg := testConfig("shared-bucket")
	cfg.ObjectTTLSeconds = 1
	pipe := testPipe(t, cfg, RoleServer, store)

	key := "default/s2c/msg_inflight"
	store.Put(key, AppendBatchFrame(nil, []byte("x")), time.Now().Add(-time.Hour))
	pipe.markActive(key)

	pipe.sweepOnce(context.Background())
	pipe.flushDeletes(context.Background())

	if !store.Has(key) {
		t.Fatal("sweeper deleted an object that is still in flight")
	}
}

func TestDeleteQueueNeverLosesKeys(t *testing.T) {
	store := newMemStore("shared-bucket")
	cfg := testConfig("shared-bucket")
	cfg.DeleteBatch = 500
	pipe := testPipe(t, cfg, RoleServer, store)

	total := maxPendingDeletes + 250
	for i := 0; i < total; i++ {
		key := "default/c2s/msg_" + itoa(i)
		store.Put(key, AppendBatchFrame(nil, []byte("x")), time.Now())
		pipe.scheduleDelete(key)
	}

	for !pipe.pendingDeleteEmpty() {
		pipe.flushDeletes(context.Background())
		if len(store.Keys("default/c2s/")) == 0 {
			break
		}
	}
	if left := store.Keys("default/c2s/"); len(left) != 0 {
		t.Fatalf("%d objects were never deleted (first %v)", len(left), left[:min(len(left), 3)])
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func TestListObjectsErrorDegradesAndSurfaces(t *testing.T) {
	store := newMemStore("broken-bucket")
	store.SetListErr(errors.New("XML syntax error on line 1: invalid character entity"))
	cfg := testConfig("broken-bucket")
	cfg.PollIntervalMs = 1
	pipe := testPipe(t, cfg, RoleClient, store)
	startPipe(t, pipe)

	waitUntil(t, 5*time.Second, "degraded pipe", pipe.Degraded)

	recvCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := pipe.ReceiveMessage(recvCtx); !errors.Is(err, transport.ErrPipeReset) {
		t.Fatalf("ReceiveMessage on a degraded pipe = %v, want ErrPipeReset", err)
	}
}

func TestEnsureBucketCreatesMissingBucket(t *testing.T) {
	store := newMemStore("existing")
	cfg := testConfig("existing")
	pipe := testPipe(t, cfg, RoleClient, store)

	if err := pipe.ensureBucket(context.Background()); err != nil {
		t.Fatalf("existing bucket: %v", err)
	}
	if created := store.Created(); len(created) != 0 {
		t.Fatalf("existing bucket was created again: %v", created)
	}

	freshStore := &emptyBucketStore{memStore: newMemStore("fresh")}
	fresh := testPipe(t, testConfig("fresh"), RoleClient, freshStore)
	if err := fresh.ensureBucket(context.Background()); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	if created := freshStore.Created(); len(created) != 1 || created[0] != "fresh" {
		t.Fatalf("created buckets = %v, want [fresh]", created)
	}

	raced := &emptyBucketStore{memStore: newMemStore("raced"), makeErr: errors.New("BucketAlreadyOwnedByYou")}
	racedPipe := testPipe(t, testConfig("raced"), RoleClient, raced)
	if err := racedPipe.ensureBucket(context.Background()); err == nil {
		t.Fatal("a non-minio MakeBucket error must not be swallowed")
	}
}

type emptyBucketStore struct {
	*memStore
	makeErr error
}

func (s *emptyBucketStore) BucketExists(context.Context, string) (bool, error) {
	return false, nil
}

func (s *emptyBucketStore) MakeBucket(ctx context.Context, bucket string) error {
	if s.makeErr != nil {
		s.createCalls = append(s.createCalls, bucket)
		return s.makeErr
	}
	return s.memStore.MakeBucket(ctx, bucket)
}

func testBatchHeaderLen(frame []byte) int {
	return int(binary.BigEndian.Uint32(frame[:4]))
}
