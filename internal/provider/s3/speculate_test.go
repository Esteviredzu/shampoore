package s3

import (
	"bytes"
	"context"
	"sort"
	"testing"
	"time"
)

func specProfile() Profile {
	p := testProfile()
	p.SpeculativeFetches = 3
	p.KeySeq = SeqKeyLayout
	p.ParseKeySeq = ParseSeqKey
	return p
}

func specPipe(t *testing.T, store Store, role string) *Pipe {
	t.Helper()
	cfg := testConfig("bucket")
	write, read := testPrefixes(cfg, role)
	pipe, err := New(Options{
		Config:      cfg,
		Profile:     specProfile(),
		Role:        role,
		WritePrefix: write,
		ReadPrefix:  read,
		SessionID:   cfg.TunnelID,
		Logger:      testLogger{},
		Store:       store,
	})
	if err != nil {
		t.Fatalf("new pipe: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	pipe.mu.Lock()
	pipe.ctx, pipe.cancel = ctx, cancel
	pipe.mu.Unlock()
	t.Cleanup(cancel)
	return pipe
}

func (p *Pipe) testHead() string {
	p.headMu.Lock()
	defer p.headMu.Unlock()
	return p.lastKey
}

func (p *Pipe) testSetHead(key string) {
	p.headMu.Lock()
	p.lastKey = key
	p.initialized = true
	p.headMu.Unlock()
}

func resetListCalls(store *memStore) {
	store.mu.Lock()
	store.listCalls = 0
	store.mu.Unlock()
}

func TestSeqKeyLayoutSortsNumerically(t *testing.T) {
	prefix := "tunnel/s2c/"
	if low, high := SeqKeyLayout(prefix, 9), SeqKeyLayout(prefix, 10); !(low < high) {
		t.Fatalf("%q sorts after %q: listing order would not be numeric", low, high)
	}
	for _, seq := range []uint64{0, 1, 9, 10, 1 << 40, 1<<63 + 7} {
		key := SeqKeyLayout(prefix, seq)
		got, ok := ParseSeqKey(prefix, key)
		if !ok || got != seq {
			t.Fatalf("ParseSeqKey(%q) = %d, %v; want %d", key, got, ok, seq)
		}
	}
	if _, ok := ParseSeqKey(prefix, defaultKeyLayout(prefix, 7, 3)); ok {
		t.Fatal("the legacy msg_<seq>_<nonce> layout must not parse as a predicted key")
	}
	if _, ok := ParseSeqKey("other/", SeqKeyLayout(prefix, 1)); ok {
		t.Fatal("a foreign prefix must not parse")
	}
}

func TestSpeculativeReadNeverLists(t *testing.T) {
	store := newMemStore("bucket")
	pipe := specPipe(t, store, RoleClient)
	prefix := "default/s2c/"
	base := uint64(41)
	pipe.testSetHead(SeqKeyLayout(prefix, base))

	store.Put(SeqKeyLayout(prefix, base+1), AppendBatchFrame(nil, []byte("a")), time.Now())
	store.Put(SeqKeyLayout(prefix, base+2), AppendBatchFrame(nil, []byte("b")), time.Now())
	resetListCalls(store)

	if delivered, err := pipe.pollOnce(context.Background()); err != nil || delivered != 2 {
		t.Fatalf("pollOnce = %d, %v; want 2 messages", delivered, err)
	}
	if store.listCalls != 0 {
		t.Fatalf("poll listed %d times: a speculative read must not need LIST", store.listCalls)
	}
	if head := pipe.testHead(); head != SeqKeyLayout(prefix, base+2) {
		t.Fatalf("cursor = %q, want the last delivered key", head)
	}
	if got := receiveWithTimeout(t, pipe, time.Second); string(got) != "a" {
		t.Fatalf("first message = %q, want a", got)
	}
	if got := receiveWithTimeout(t, pipe, time.Second); string(got) != "b" {
		t.Fatalf("second message = %q, want b", got)
	}
}

func TestSpeculativeReadStopsAtAHole(t *testing.T) {
	store := newMemStore("bucket")
	pipe := specPipe(t, store, RoleClient)
	prefix := "default/s2c/"
	base := uint64(41)
	pipe.testSetHead(SeqKeyLayout(prefix, base))

	store.Put(SeqKeyLayout(prefix, base+1), AppendBatchFrame(nil, []byte("a")), time.Now())
	store.Put(SeqKeyLayout(prefix, base+3), AppendBatchFrame(nil, []byte("c")), time.Now())
	resetListCalls(store)

	if delivered, err := pipe.pollOnce(context.Background()); err != nil || delivered != 1 {
		t.Fatalf("pollOnce = %d, %v; want only the contiguous object", delivered, err)
	}
	if head := pipe.testHead(); head != SeqKeyLayout(prefix, base+1) {
		t.Fatalf("cursor = %q, want it to stop at the hole", head)
	}
	if got := receiveWithTimeout(t, pipe, time.Second); string(got) != "a" {
		t.Fatalf("message = %q, want a", got)
	}

	store.Put(SeqKeyLayout(prefix, base+2), AppendBatchFrame(nil, []byte("b")), time.Now())
	if delivered, err := pipe.pollOnce(context.Background()); err != nil || delivered != 2 {
		t.Fatalf("pollOnce after the hole filled = %d, %v; want 2", delivered, err)
	}
	if got := receiveWithTimeout(t, pipe, time.Second); string(got) != "b" {
		t.Fatalf("third message = %q, want b", got)
	}
	if got := receiveWithTimeout(t, pipe, time.Second); string(got) != "c" {
		t.Fatalf("fourth message = %q, want c", got)
	}
}

func TestCaughtUpRoundFallsBackToAListOnce(t *testing.T) {
	store := newMemStore("bucket")
	pipe := specPipe(t, store, RoleClient)
	prefix := "default/s2c/"
	base := uint64(41)
	pipe.testSetHead(SeqKeyLayout(prefix, base))
	resetListCalls(store)

	if delivered, err := pipe.pollOnce(context.Background()); err != nil || delivered != 0 {
		t.Fatalf("empty pollOnce = %d, %v", delivered, err)
	}
	if store.listCalls != 1 {
		t.Fatalf("caught-up round listed %d times, want 1", store.listCalls)
	}
	if delivered, err := pipe.pollOnce(context.Background()); err != nil || delivered != 0 {
		t.Fatalf("second empty pollOnce = %d, %v", delivered, err)
	}
	if store.listCalls != 1 {
		t.Fatalf("quiet pipe listed %d times, want to keep predicting", store.listCalls)
	}
}

func TestContiguousListedHoldsBackAHole(t *testing.T) {
	store := newMemStore("bucket")
	pipe := specPipe(t, store, RoleClient)
	prefix := "default/s2c/"
	base := uint64(1 << 40)
	start := SeqKeyLayout(prefix, base)

	listed := []listedObject{
		{key: SeqKeyLayout(prefix, base+1)},
		{key: SeqKeyLayout(prefix, base+3)},
	}
	if got := pipe.contiguousListed(listed, start); len(got) != 1 {
		t.Fatalf("contiguous run = %d objects, want only the one before the hole", len(got))
	}

	contiguous := []listedObject{
		{key: SeqKeyLayout(prefix, base+1)},
		{key: SeqKeyLayout(prefix, base+2)},
		{key: SeqKeyLayout(prefix, base+3)},
	}
	if got := pipe.contiguousListed(contiguous, start); len(got) != len(contiguous) {
		t.Fatalf("contiguous run = %d objects, want %d", len(got), len(contiguous))
	}

	restarted := []listedObject{
		{key: SeqKeyLayout(prefix, base+maxContiguousGap+100)},
	}
	if got := pipe.contiguousListed(restarted, start); len(got) != 1 {
		t.Fatalf("restarted peer = %d objects, want the listing accepted", len(got))
	}

	silo := testPipe(t, testConfig("bucket"), RoleClient, newMemStore("bucket"))
	if got := silo.contiguousListed(listed, start); len(got) != len(listed) {
		t.Fatalf("silo listing = %d objects, want all of them", len(got))
	}
}

func TestContiguousListedStepsOverAStaleGap(t *testing.T) {
	prevGrace := IncompleteBatchGrace
	IncompleteBatchGrace = 20 * time.Millisecond
	t.Cleanup(func() { IncompleteBatchGrace = prevGrace })

	store := newMemStore("bucket")
	pipe := specPipe(t, store, RoleClient)
	prefix := "default/s2c/"
	base := uint64(41)
	start := SeqKeyLayout(prefix, base)
	listed := []listedObject{
		{key: SeqKeyLayout(prefix, base+1)},
		{key: SeqKeyLayout(prefix, base+3)},
	}

	if got := pipe.contiguousListed(listed, start); len(got) != 1 {
		t.Fatalf("fresh hole = %d objects, want it held back", len(got))
	}
	time.Sleep(40 * time.Millisecond)
	if got := pipe.contiguousListed(listed, start); len(got) != 2 {
		t.Fatalf("stale hole = %d objects, want the cursor to step over it", len(got))
	}
}

func TestSequenceCounterStepsByOne(t *testing.T) {
	store := newMemStore("bucket")
	cfg := testConfig("bucket")
	profile := specProfile()
	profile.MinObjectKB = 1
	profile.MaxObjectKB = 1
	profile.ASAPFlush = false
	profile.BatchWindowMs = 1
	pipe := startedPipe(t, profile, cfg, RoleClient, store)
	write, _ := testPrefixes(cfg, RoleClient)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte("x"), 2048)
	if err := pipe.SendMessage(ctx, payload, ""); err != nil {
		t.Fatalf("send: %v", err)
	}
	if err := pipe.SendMessage(ctx, payload, ""); err != nil {
		t.Fatalf("send: %v", err)
	}

	waitUntil(t, 3*time.Second, "two objects", func() bool {
		return len(storeObjects(t, store, write)) >= 2
	})
	first, ok := ParseSeqKey(write, objectKeys(t, store, write)[0])
	if !ok {
		t.Fatal("object key is not a predictable sequence key")
	}
	if second := pipe.seq.Load(); second != first+1 {
		t.Fatalf("sequence = %d, want the contiguous %d", second, first+1)
	}
}

func TestWriteSequenceResumesAboveTheBucket(t *testing.T) {
	store := newMemStore("bucket")
	cfg := testConfig("bucket")
	write, _ := testPrefixes(cfg, RoleClient)

	base := uint64(time.Now().UnixNano()) + 1_000_000
	for i := uint64(1); i <= 7; i++ {
		store.Put(SeqKeyLayout(write, base+i), AppendBatchFrame(nil, []byte("old")), time.Now())
	}

	profile := specProfile()
	profile.MinObjectKB = 1
	profile.MaxObjectKB = 1
	profile.ASAPFlush = false
	profile.BatchWindowMs = 1
	pipe := startedPipe(t, profile, cfg, RoleClient, store)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := pipe.SendMessage(ctx, bytes.Repeat([]byte("n"), 2048), ""); err != nil {
		t.Fatalf("send: %v", err)
	}

	waitUntil(t, 3*time.Second, "the next object", func() bool {
		return store.Has(SeqKeyLayout(write, base+8))
	})
	if got := pipe.seq.Load(); got != base+8 {
		t.Fatalf("sequence = %d, want %d", got, base+8)
	}
}

func TestSpeculationFallsBackToTheLegacyLayout(t *testing.T) {
	store := newMemStore("bucket")
	pipe := specPipe(t, store, RoleClient)
	pipe.testSetHead("default/s2c/" + defaultKeyLayout("", 7, 3))
	resetListCalls(store)

	store.Put("default/s2c/msg_legacy", AppendBatchFrame(nil, []byte("old")), time.Now())
	if delivered, err := pipe.pollOnce(context.Background()); err != nil || delivered != 1 {
		t.Fatalf("pollOnce = %d, %v; want the legacy object via LIST", delivered, err)
	}
	if store.listCalls == 0 {
		t.Fatal("an unpredictable cursor must fall back to LIST")
	}
}

func startedPipe(t *testing.T, profile Profile, cfg Config, role string, store Store) *Pipe {
	t.Helper()
	write, read := testPrefixes(cfg, role)
	pipe, err := New(Options{
		Config:      cfg,
		Profile:     profile,
		Role:        role,
		WritePrefix: write,
		ReadPrefix:  read,
		SessionID:   cfg.TunnelID,
		Logger:      testLogger{},
		Store:       store,
	})
	if err != nil {
		t.Fatalf("new pipe: %v", err)
	}
	startPipe(t, pipe)
	return pipe
}

func storeObjects(t *testing.T, store *memStore, prefix string) []ObjectMeta {
	t.Helper()
	objects, err := store.ListObjects(context.Background(), store.bucket, ListOptions{Prefix: prefix})
	if err != nil {
		t.Fatalf("list %q: %v", prefix, err)
	}
	sort.Slice(objects, func(i, j int) bool { return objects[i].Key < objects[j].Key })
	return objects
}

func objectKeys(t *testing.T, store *memStore, prefix string) []string {
	t.Helper()
	objects := storeObjects(t, store, prefix)
	keys := make([]string, 0, len(objects))
	for _, obj := range objects {
		keys = append(keys, obj.Key)
	}
	return keys
}

func TestWriteSequenceResumesAboveLegacyKeys(t *testing.T) {
	store := newMemStore("bucket")
	cfg := testConfig("bucket")
	write, _ := testPrefixes(cfg, RoleClient)

	const legacySeq = uint64(4_700_000_000_000_000_000)
	legacy := defaultKeyLayout(write, legacySeq, 42)
	if _, ok := ParseSeqKey(write, legacy); ok {
		t.Fatal("the legacy layout must not parse as a predicted key")
	}
	store.Put(legacy, AppendBatchFrame(nil, []byte("old")), time.Now())

	profile := specProfile()
	profile.MinObjectKB = 1
	profile.MaxObjectKB = 1
	profile.ASAPFlush = false
	profile.BatchWindowMs = 1
	pipe := startedPipe(t, profile, cfg, RoleClient, store)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := pipe.SendMessage(ctx, bytes.Repeat([]byte("n"), 2048), ""); err != nil {
		t.Fatalf("send: %v", err)
	}

	want := SeqKeyLayout(write, legacySeq+1)
	waitUntil(t, 3*time.Second, "the next object", func() bool { return store.Has(want) })
	if !(legacy < want) {
		t.Fatalf("new key %q sorts before the legacy %q: the peer cursor would miss it", want, legacy)
	}
	if got := pipe.seq.Load(); got != legacySeq+1 {
		t.Fatalf("sequence = %d, want %d", got, legacySeq+1)
	}
}
