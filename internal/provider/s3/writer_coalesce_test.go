package s3

import (
	"bytes"
	"context"
	"testing"
	"time"
)

func batchProfile(minKB, maxKB int) Profile {
	p := testProfile()
	p.ASAPFlush = false
	p.MinObjectKB = minKB
	p.MaxObjectKB = maxKB
	p.FlushMs = 5
	p.BatchWindowMs = 5
	return p
}

func TestCoalesceFurtherDecidesFromRateAndState(t *testing.T) {
	now := time.Now()
	since := now.Add(-35 * time.Millisecond)

	streaming := &Pipe{cfg: testConfig("bucket"), profile: batchProfile(128, 1024)}
	streaming.lastFrameAt.Store(now.UnixNano())

	if !streaming.coalesceFurther(17<<10, 128<<10, since, now) {
		t.Fatal("a live stream below MinFileSizeKB must keep coalescing")
	}

	if streaming.coalesceFurther(200, 128<<10, since, now) {
		t.Fatal("a trickle must not wait for MinFileSizeKB")
	}

	if streaming.coalesceFurther(129<<10, 128<<10, since, now) {
		t.Fatal("an object at MinFileSizeKB must be committed")
	}

	if streaming.coalesceFurther(17<<10, 128<<10, now.Add(-maxCoalesceWindow), now) {
		t.Fatal("coalescing must not outlive the ceiling")
	}

	idle := &Pipe{cfg: testConfig("bucket"), profile: batchProfile(128, 1024)}
	if idle.coalesceFurther(17<<10, 128<<10, since, now) {
		t.Fatal("a quiet pipe must flush")
	}

	asap := &Pipe{cfg: testConfig("bucket"), profile: testProfile()}
	asap.lastFrameAt.Store(now.UnixNano())
	if asap.coalesceFurther(17<<10, 128<<10, since, now) {
		t.Fatal("ASAPFlush must never wait")
	}

	uploading := &Pipe{cfg: testConfig("bucket"), profile: batchProfile(128, 1024)}
	uploading.uploads.Store(1)
	if !uploading.coalesceFurther(17<<10, 128<<10, since, now) {
		t.Fatal("an in-flight PUT must count as live traffic")
	}
}

func TestWriterBatchesASlowStreamIntoOneObject(t *testing.T) {
	store := newMemStore("bucket")
	cfg := testConfig("bucket")
	cfg.MinFileSizeKB = 64
	cfg.MaxFileSizeKB = 128
	pipe := startedPipe(t, batchProfile(64, 128), cfg, RoleClient, store)
	write, _ := testPrefixes(cfg, RoleClient)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	frame := bytes.Repeat([]byte("v"), 4<<10)
	for i := 0; i < 10; i++ {
		if err := pipe.SendMessage(ctx, frame, ""); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
		time.Sleep(8 * time.Millisecond)
	}

	waitUntil(t, 3*time.Second, "the coalesced object", func() bool {
		return store.Count(write) >= 1
	})

	time.Sleep(350 * time.Millisecond)

	objects := storeObjects(t, store, write)
	if len(objects) != 1 {
		t.Fatalf("%d objects for 40 KB of frames over 80 ms, want 1", len(objects))
	}
	if want := int64(10 * (len(frame) + 4)); objects[0].Size != want {
		t.Fatalf("object size = %d, want %d", objects[0].Size, want)
	}
}

func TestWriterKeepsFastStreamObjectsNearMinSize(t *testing.T) {
	store := newMemStore("bucket")
	cfg := testConfig("bucket")
	cfg.MinFileSizeKB = 64
	cfg.MaxFileSizeKB = 128
	pipe := startedPipe(t, batchProfile(64, 128), cfg, RoleClient, store)
	write, _ := testPrefixes(cfg, RoleClient)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	frame := bytes.Repeat([]byte("v"), 8<<10)
	const frames = 40
	for i := 0; i < frames; i++ {
		if err := pipe.SendMessage(ctx, frame, ""); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}

	waitUntil(t, 3*time.Second, "the stream to land", func() bool {
		return store.Count(write) >= 3
	})
	time.Sleep(350 * time.Millisecond)

	objects := storeObjects(t, store, write)
	total := int64(frames * (len(frame) + 4))
	if len(objects) > 6 {
		t.Fatalf("%d objects for %d bytes: frames are not being coalesced", len(objects), total)
	}
	for i := 0; i < len(objects)-1; i++ {
		if objects[i].Size < int64(64<<10) {
			t.Fatalf("object %d is %d bytes, want >= %d", i, objects[i].Size, 64<<10)
		}
	}
}
