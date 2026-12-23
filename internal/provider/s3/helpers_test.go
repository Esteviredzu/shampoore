package s3

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type testLogger struct{}

func (testLogger) Trace(...any)                         {}
func (testLogger) Debug(...any)                         {}
func (testLogger) Info(...any)                          {}
func (testLogger) Warn(...any)                          {}
func (testLogger) Error(...any)                         {}
func (testLogger) Fatal(...any)                         {}
func (testLogger) Panic(...any)                         {}
func (testLogger) TraceContext(context.Context, ...any) {}
func (testLogger) DebugContext(context.Context, ...any) {}
func (testLogger) InfoContext(context.Context, ...any)  {}
func (testLogger) WarnContext(context.Context, ...any)  {}
func (testLogger) ErrorContext(context.Context, ...any) {}
func (testLogger) FatalContext(context.Context, ...any) {}
func (testLogger) PanicContext(context.Context, ...any) {}

func testProfile() Profile {
	p := DefaultProfile()
	p.MinObjectKB = 1
	p.MaxObjectKB = 2
	p.FlushMs = 5
	p.BatchWindowMs = 5
	p.PollIntervalMs = 10
	p.DeleteFlushMs = 20
	return p
}

func testConfig(bucket string) Config {
	cfg := DefaultConfig()
	cfg.Endpoint = "s3.test"
	cfg.AccessKey = "access"
	cfg.SecretKey = "secret"
	cfg.Bucket = bucket
	cfg.TunnelID = "default"
	cfg.MinFileSizeKB = 1
	cfg.MaxFileSizeKB = 2
	cfg.FlushMs = 5
	cfg.PollIntervalMs = 10
	return cfg
}

func testPipe(t *testing.T, cfg Config, role string, store Store) *Pipe {
	t.Helper()
	if cfg.TunnelID == "" {
		cfg.TunnelID = "default"
	}
	write, read := testPrefixes(cfg, role)
	pipe, err := New(Options{
		Config:      cfg,
		Profile:     testProfile(),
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
	return pipe
}

func testPrefixes(cfg Config, role string) (write, read string) {
	base := cfg.TunnelID + "/"
	if cfg.UserID != "" {
		base += "users/" + cfg.UserID + "/"
	}
	write = base + "c2s/"
	read = base + "s2c/"
	if role == RoleServer {
		write, read = read, write
	}
	return write, read
}

func startPipe(t *testing.T, pipe *Pipe) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(func() {
		cancel()
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer stopCancel()
		_ = pipe.Stop(stopCtx)
	})
	if err := pipe.Start(ctx); err != nil {
		t.Fatalf("start pipe: %v", err)
	}
}

func waitUntil(t *testing.T, timeout time.Duration, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if fn() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func receiveWithTimeout(t *testing.T, pipe *Pipe, timeout time.Duration) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	data, err := pipe.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("receive: %v", err)
	}
	return data
}

type countingStore struct {
	*memStore
	calls  atomic.Int32
	stall  bool
	stallN int32
}

func newCountingStore(bucket string) *countingStore {
	return &countingStore{memStore: newMemStore(bucket)}
}

func (s *countingStore) ListObjects(ctx context.Context, bucket string, opts ListOptions) ([]ObjectMeta, error) {
	n := s.calls.Add(1)
	if s.stall && (s.stallN == 0 || n > s.stallN) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.memStore.ListObjects(ctx, bucket, opts)
}

var (
	_ = sync.Mutex{}
	_ = testLogger{}
)

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var digits [20]byte
	pos := len(digits)
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		pos--
		digits[pos] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		pos--
		digits[pos] = '-'
	}
	return string(digits[pos:])
}
