package muserserver

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/transport"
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

type inertTransport struct {
	stopped atomic.Bool
}

func (*inertTransport) Start(context.Context) error { return nil }
func (t *inertTransport) Stop(context.Context) error {
	t.stopped.Store(true)
	return nil
}
func (*inertTransport) Send(context.Context, []byte) error { return nil }
func (*inertTransport) Receive(ctx context.Context) ([]byte, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
func (*inertTransport) MaxMessageSize() int   { return 1 << 20 }
func (*inertTransport) BytesDelivered() int64 { return 0 }
func (*inertTransport) BytesAcked() int64     { return 0 }

func waitUntil(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func registryWith(t *testing.T, ids ...string) *auth.UserRegistry {
	t.Helper()
	registry := auth.NewRegistry()
	for _, id := range ids {
		if err := registry.Upsert(auth.UserSpec{UserID: id, Enabled: true}); err != nil {
			t.Fatalf("upsert %s: %v", id, err)
		}
	}
	return registry
}

func newTestServer(t *testing.T, registry *auth.UserRegistry, dial func(context.Context, UserSession) (transport.Transport, error)) *Server {
	t.Helper()
	srv := New(Spec{
		Name:     "test",
		Registry: registry,
		Retry:    10 * time.Millisecond,
		Dial:     dial,
	}, logging.New("muserserver-test", false))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})
	return srv
}

func TestStartsOneSessionPerActiveUser(t *testing.T) {
	registry := registryWith(t, "alice", "bob")
	var dials atomic.Int32

	srv := newTestServer(t, registry, func(context.Context, UserSession) (transport.Transport, error) {
		dials.Add(1)
		return &inertTransport{}, nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	waitUntil(t, 5*time.Second, "two sessions", func() bool { return srv.SessionCount() == 2 })
	waitUntil(t, 5*time.Second, "two dials", func() bool { return dials.Load() == 2 })
	if !srv.HasSession("alice") || !srv.HasSession("bob") {
		t.Fatalf("sessions = %d (alice=%v bob=%v)", srv.SessionCount(), srv.HasSession("alice"), srv.HasSession("bob"))
	}
}

func TestFollowsRegistryRemoval(t *testing.T) {
	registry := registryWith(t, "alice", "bob")
	srv := newTestServer(t, registry, func(context.Context, UserSession) (transport.Transport, error) {
		return &inertTransport{}, nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	waitUntil(t, 5*time.Second, "two sessions", func() bool { return srv.SessionCount() == 2 })

	registry.Remove("alice")
	waitUntil(t, 5*time.Second, "alice removal", func() bool {
		return !srv.HasSession("alice") && srv.HasSession("bob")
	})
}

func TestAddingUserWhileRunning(t *testing.T) {
	registry := registryWith(t, "alice")
	srv := newTestServer(t, registry, func(context.Context, UserSession) (transport.Transport, error) {
		return &inertTransport{}, nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	waitUntil(t, 5*time.Second, "alice session", func() bool { return srv.HasSession("alice") })

	if err := registry.Upsert(auth.UserSpec{UserID: "carol", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 5*time.Second, "carol session", func() bool { return srv.HasSession("carol") })
}

func TestRetriesRejectedTube(t *testing.T) {
	registry := registryWith(t, "alice")
	var mu sync.Mutex
	var calls int
	var tubes []*inertTransport

	srv := newTestServer(t, registry, func(context.Context, UserSession) (transport.Transport, error) {
		tr := &inertTransport{}
		mu.Lock()
		tubes = append(tubes, tr)
		mu.Unlock()
		return tr, nil
	})
	srv.SetTransportSink(func(string, transport.Transport) (func(), <-chan struct{}) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 1 {
			return nil, nil
		}
		done := make(chan struct{})
		close(done)
		return func() {}, done
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	waitUntil(t, 5*time.Second, "aggregator retry", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return calls >= 2
	})
	mu.Lock()
	first := tubes[0]
	mu.Unlock()
	if !first.stopped.Load() {
		t.Fatal("the refused tube was not stopped: it would leak its readers")
	}
}

func TestRetryBackoffSurvivesDialErrors(t *testing.T) {
	registry := registryWith(t, "alice")
	var attempts atomic.Int32

	srv := newTestServer(t, registry, func(context.Context, UserSession) (transport.Transport, error) {
		if attempts.Add(1) < 3 {
			return nil, errors.New("dial failed")
		}
		return &inertTransport{}, nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}

	waitUntil(t, 5*time.Second, "three dial attempts", func() bool { return attempts.Load() >= 3 })
	if !srv.HasSession("alice") {
		t.Fatal("alice has no session after a successful retry")
	}
}

func TestKeyRotationRestartsSession(t *testing.T) {
	registry := auth.NewRegistry()
	if err := registry.Upsert(auth.UserSpec{UserID: "alice", Enabled: true, EncryptionPassword: "key-1"}); err != nil {
		t.Fatal(err)
	}
	var keys sync.Map
	dials := 0
	srv := New(Spec{
		Name:     "test",
		Registry: registry,
		Retry:    10 * time.Millisecond,
		Key: func(fallback, userID string) (string, error) {
			return auth.NewRegistryPasswordResolver(registry, fallback)(userID)
		},
		Dial: func(_ context.Context, sess UserSession) (transport.Transport, error) {
			dials++
			keys.Store(sess.UserID, sess.Key)
			return &inertTransport{}, nil
		},
	}, logging.New("muserserver-test", false))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	waitUntil(t, 5*time.Second, "first dial", func() bool {
		key, ok := keys.Load("alice")
		return ok && key == "key-1"
	})

	if err := registry.Upsert(auth.UserSpec{UserID: "alice", Enabled: true, EncryptionPassword: "key-2"}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 5*time.Second, "rotated key", func() bool {
		key, ok := keys.Load("alice")
		return ok && key == "key-2"
	})
}

func TestTelemetryNamesLayersAfterTransport(t *testing.T) {
	registry := registryWith(t, "alice")
	srv := newTestServer(t, registry, func(context.Context, UserSession) (transport.Transport, error) {
		return &inertTransport{}, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	waitUntil(t, 5*time.Second, "session", func() bool { return srv.HasSession("alice") })

	waitUntil(t, 5*time.Second, "telemetry", func() bool {
		layers := srv.WalkLayers()
		if len(layers) == 0 {
			return false
		}
		for _, layer := range layers {
			if layer.Type != "test" {
				t.Fatalf("layer type = %q, want the transport kind", layer.Type)
			}
		}
		return layers[0].Kind == "mux"
	})
}

func TestStopWaitsForSessions(t *testing.T) {
	registry := registryWith(t, "alice", "bob")
	srv := newTestServer(t, registry, func(context.Context, UserSession) (transport.Transport, error) {
		return &inertTransport{}, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	waitUntil(t, 5*time.Second, "two sessions", func() bool { return srv.SessionCount() == 2 })

	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer stopCancel()
	if err := srv.Stop(stopCtx); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if got := srv.SessionCount(); got != 0 {
		t.Fatalf("sessions after stop = %d, want 0", got)
	}
}
