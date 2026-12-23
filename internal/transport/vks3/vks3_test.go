package vks3

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/provider/s3"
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

var _ logging.ContextLogger = testLogger{}

type fakeStore struct {
	mu      sync.Mutex
	bucket  string
	exists  bool
	created []string
	history []string
	objects map[string][]byte
}

func newFakeStore(bucket string, exists bool) *fakeStore {
	return &fakeStore{
		bucket:  bucket,
		exists:  exists,
		objects: make(map[string][]byte),
	}
}

func (s *fakeStore) BucketExists(_ context.Context, bucket string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bucket == s.bucket && s.exists, nil
}

func (s *fakeStore) MakeBucket(_ context.Context, bucket string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.created = append(s.created, bucket)
	if bucket != s.bucket {
		return errors.New("access denied")
	}
	s.exists = true
	return nil
}

func (s *fakeStore) PutObject(_ context.Context, bucket, key string, body []byte, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if bucket != s.bucket {
		return errors.New("no such bucket")
	}
	s.objects[key] = append([]byte(nil), body...)
	s.history = append(s.history, key)
	return nil
}

func (s *fakeStore) GetObject(_ context.Context, bucket, key string, limit int64) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if bucket != s.bucket {
		return nil, errors.New("no such bucket")
	}
	data, ok := s.objects[key]
	if !ok {
		return nil, s3.ErrNotFound
	}
	if limit > 0 && int64(len(data)) > limit {
		return append([]byte(nil), data[:limit]...), nil
	}
	return append([]byte(nil), data...), nil
}

func (s *fakeStore) ListObjects(_ context.Context, bucket string, opts s3.ListOptions) ([]s3.ObjectMeta, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if bucket != s.bucket {
		return nil, errors.New("no such bucket")
	}
	out := make([]s3.ObjectMeta, 0, len(s.objects))
	for key, data := range s.objects {
		if opts.Prefix != "" && !strings.HasPrefix(key, opts.Prefix) {
			continue
		}
		if opts.StartAfter != "" && key <= opts.StartAfter {
			continue
		}
		out = append(out, s3.ObjectMeta{Key: key, Size: int64(len(data)), Modified: time.Now().UnixNano()})
	}
	return out, nil
}

func (s *fakeStore) RemoveObjects(_ context.Context, bucket string, keys []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if bucket != s.bucket {
		return errors.New("no such bucket")
	}
	for _, key := range keys {
		delete(s.objects, key)
	}
	return nil
}

func (s *fakeStore) CloseIdleConnections() {}

func (s *fakeStore) createdBuckets() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.created...)
}

func (s *fakeStore) recorded(prefix string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, key := range s.history {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

func testConfig(bucket string) Config {
	cfg := DefaultConfig()
	cfg.Endpoint = "s3.test"
	cfg.AccessKey = "ak"
	cfg.SecretKey = "sk"
	cfg.TunnelID = "route-7"
	cfg.Bucket = bucket
	return cfg
}

func TestBucketIsProvisionedNeutrallyWhenEmpty(t *testing.T) {
	cfg := testConfig("")
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if cfg.Bucket == "" {
		t.Fatal("an empty bucket was not provisioned")
	}
	if !strings.HasPrefix(cfg.Bucket, bucketPrefix) {
		t.Fatalf("bucket %q does not use the neutral prefix", cfg.Bucket)
	}
	if strings.Contains(strings.ToLower(cfg.Bucket), "shampoore") {
		t.Fatalf("bucket %q leaks the project name", cfg.Bucket)
	}
	if !ValidBucketName(cfg.Bucket) {
		t.Fatalf("bucket %q is not a valid S3 name", cfg.Bucket)
	}
	if other := BucketFor("route-8"); other == cfg.Bucket {
		t.Fatal("two tunnels derived the same bucket name")
	}
	if again := BucketFor("route-7"); again != cfg.Bucket {
		t.Fatalf("bucket derivation is not deterministic (%q vs %q)", cfg.Bucket, again)
	}
}

func TestEngineCreatesTheProvisionedBucketOnStart(t *testing.T) {
	cfg := testConfig("")
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	store := newFakeStore(cfg.Bucket, false)
	pipe, err := newPipeWithStore(&cfg, app.RoleClient, testLogger{}, store)
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	startPipe(t, pipe)

	created := store.createdBuckets()
	if len(created) != 1 || created[0] != cfg.Bucket {
		t.Fatalf("created buckets = %v, want [%s]", created, cfg.Bucket)
	}
	if strings.Contains(strings.ToLower(created[0]), "shampoore") {
		t.Fatalf("provisioned bucket leaks the project name: %q", created[0])
	}
}

func TestEngineUsesAnExplicitBucketAndStillCreatesIt(t *testing.T) {
	const bucket = "media-cache-existing"
	cfg := testConfig(bucket)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if cfg.Bucket != bucket {
		t.Fatalf("explicit bucket was replaced: %q", cfg.Bucket)
	}

	store := newFakeStore(bucket, false)
	pipe, err := newPipeWithStore(&cfg, app.RoleClient, testLogger{}, store)
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	startPipe(t, pipe)

	if created := store.createdBuckets(); len(created) != 1 || created[0] != bucket {
		t.Fatalf("created buckets = %v, want [%s]", created, bucket)
	}
}

func TestExistingBucketIsNotRecreated(t *testing.T) {
	const bucket = "media-cache-ready"
	cfg := testConfig(bucket)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	store := newFakeStore(bucket, true)
	pipe, err := newPipeWithStore(&cfg, app.RoleClient, testLogger{}, store)
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	startPipe(t, pipe)

	if created := store.createdBuckets(); len(created) != 0 {
		t.Fatalf("an existing bucket was created again: %v", created)
	}
}

func TestConfigRejectsInvalidBucketAndMissingKeys(t *testing.T) {
	cfg := testConfig("Not A Bucket")
	if err := cfg.Validate(); err == nil {
		t.Fatal("an invalid bucket name was accepted")
	}

	cfg = testConfig("")
	cfg.AccessKey = ""
	if err := cfg.Validate(); err == nil {
		t.Fatal("missing access_key was accepted")
	}
}

func TestEndpointDefaultsAndSchemeNormalization(t *testing.T) {
	cfg := DefaultConfig()
	cfg.AccessKey, cfg.SecretKey = "ak", "sk"
	cfg.Endpoint = "https://hb.kz-ast.vkcloud-storage.ru/"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if cfg.Endpoint != "hb.kz-ast.vkcloud-storage.ru" {
		t.Fatalf("endpoint = %q", cfg.Endpoint)
	}

	insecure := DefaultConfig()
	insecure.AccessKey, insecure.SecretKey = "ak", "sk"
	insecure.Endpoint = "http://127.0.0.1:9000"
	if err := insecure.Validate(); err != nil {
		t.Fatalf("validate insecure: %v", err)
	}
	if insecure.UseSSL {
		t.Fatal("http:// endpoint must disable TLS")
	}
	if insecure.Endpoint != "127.0.0.1:9000" {
		t.Fatalf("insecure endpoint = %q", insecure.Endpoint)
	}

	cfg = DefaultConfig()
	cfg.AccessKey, cfg.SecretKey = "ak", "sk"
	cfg.Endpoint = ""
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if cfg.Endpoint != DefaultEndpoint {
		t.Fatalf("empty endpoint fell back to %q, want %q", cfg.Endpoint, DefaultEndpoint)
	}
	if cfg.Region != DefaultRegion {
		t.Fatalf("region = %q, want %q", cfg.Region, DefaultRegion)
	}
}

func TestURLCodecRoundTrip(t *testing.T) {
	descriptor, ok := app.DescriptorFor(kind)
	if !ok || descriptor.EncodeURL == nil || descriptor.DecodeURL == nil {
		t.Fatalf("%s descriptor is missing URL codecs", kind)
	}

	cfg := DefaultConfig()
	cfg.Endpoint = "hb.kz-ast.vkcloud-storage.ru"
	cfg.AccessKey = "ak"
	cfg.SecretKey = "sk"
	cfg.Bucket = BucketFor("route-7")
	cfg.Region = "kz-ast"
	cfg.TunnelID = "route-7"
	cfg.UserID = "alice"
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}

	q := url.Values{}
	if err := descriptor.EncodeURL(raw, q); err != nil {
		t.Fatalf("encode: %v", err)
	}
	for key, want := range map[string]string{
		"endpoint":   cfg.Endpoint,
		"bucket":     cfg.Bucket,
		"access_key": "ak",
		"secret_key": "sk",
		"region":     "kz-ast",
		"tunnel_id":  "route-7",
		"user_id":    "alice",
	} {
		if got := q.Get(key); got != want {
			t.Errorf("%s = %q, want %q", key, got, want)
		}
	}

	decoded, err := descriptor.DecodeURL(q)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	var back Config
	if err := json.Unmarshal(decoded, &back); err != nil {
		t.Fatalf("decode json: %v", err)
	}
	if back.Endpoint != cfg.Endpoint || back.Bucket != cfg.Bucket ||
		back.AccessKey != cfg.AccessKey || back.SecretKey != cfg.SecretKey ||
		back.Region != cfg.Region || back.TunnelID != cfg.TunnelID || back.UserID != cfg.UserID {
		t.Fatalf("round trip lost fields: %+v vs %+v", back, cfg)
	}
}

func TestDescriptorDoesNotExposeRelay(t *testing.T) {
	descriptor, ok := app.DescriptorFor(kind)
	if !ok {
		t.Fatalf("%s descriptor is missing", kind)
	}
	if descriptor.Caps.Relay != nil {
		t.Fatal("vks3 must not declare Relay capabilities")
	}
	if descriptor.Caps.Multiuser == nil {
		t.Fatal("vks3 must support multiuser")
	}
	if descriptor.Caps.Secrets == nil {
		t.Fatal("vks3 must provision bucket and tunnel_id secrets")
	}
	specs := descriptor.Caps.Secrets.SecretSpecs()
	byKey := map[string]bool{}
	for _, spec := range specs {
		byKey[spec.Key] = true
	}
	if !byKey["bucket"] || !byKey["tunnel_id"] {
		t.Fatalf("secret specs = %v, want bucket and tunnel_id", byKey)
	}
	for _, spec := range specs {
		if spec.Key == "access_key" || spec.Key == "secret_key" {
			t.Fatalf("%s must never be auto-generated", spec.Key)
		}
	}
}

func TestProfileMatchesVKCloudEconomy(t *testing.T) {
	p := Profile()
	if p.PollIntervalMs != 40 || p.MinPollIntervalMs != 40 {
		t.Fatalf("poll interval = %d (floor %d)", p.PollIntervalMs, p.MinPollIntervalMs)
	}
	if p.PollBurstPolls != 25 || p.PollBurstFloor != 10*time.Millisecond {
		t.Fatalf("burst = %d x %s", p.PollBurstPolls, p.PollBurstFloor)
	}
	if p.QuietPollAfter != 45*time.Second {
		t.Fatalf("quiet poll after = %s", p.QuietPollAfter)
	}
	if p.FetchWorkers != 12 || p.UploadWorkers != 6 || p.FetchWindow != 24 {
		t.Fatalf("workers = fetch %d / upload %d / window %d", p.FetchWorkers, p.UploadWorkers, p.FetchWindow)
	}
	if p.MinObjectKB != 128 || p.MaxObjectKB != 1024 {
		t.Fatalf("object sizes = %d..%d KB", p.MinObjectKB, p.MaxObjectKB)
	}
	if p.DeleteBatch < 2 || p.DeleteFlushMs != 200 {
		t.Fatalf("delete = batch %d / %d ms", p.DeleteBatch, p.DeleteFlushMs)
	}
	if p.ObjectTTL != 30*time.Second || p.MaxBucketBytes != 128<<20 {
		t.Fatalf("bucket bounds = %s / %d", p.ObjectTTL, p.MaxBucketBytes)
	}
	if !p.HTTP2 || p.HeaderMode != s3.HeaderModeSDK || p.BucketLookup != s3.LookupAuto {
		t.Fatalf("wire profile = http2 %v / %q / %q", p.HTTP2, p.HeaderMode, p.BucketLookup)
	}
	if !p.Predictable() || p.KeySeq == nil || p.ParseKeySeq == nil || p.SpeculativeFetches != 3 {
		t.Fatalf("speculative read = %d fetches, key seq %v", p.SpeculativeFetches, p.KeySeq != nil)
	}
}

func startPipe(t *testing.T, pipe *s3.Pipe) {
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
		time.Sleep(10 * time.Millisecond)
	}
}

func echoAllStreams(ctx context.Context, mux multiplexing.StreamMultiplexer) error {
	for {
		stream, err := mux.AcceptStream(ctx)
		if err != nil {
			return err
		}
		go func(st multiplexing.Stream) {
			defer st.Close()
			_ = st.SetDeadline(time.Now().Add(30 * time.Second))
			buf := make([]byte, 32*1024)
			for {
				n, err := st.Read(buf)
				if n > 0 {
					if _, werr := st.Write(buf[:n]); werr != nil {
						return
					}
				}
				if err != nil {
					return
				}
			}
		}(stream)
	}
}

func newClientPipe(t *testing.T, cfg Config, store s3.Store, userID, key string) *tunnel.TunnelMultiplexer {
	t.Helper()
	clientCfg := cfg
	clientCfg.UserID = userID
	if err := clientCfg.Validate(); err != nil {
		t.Fatalf("client config %s: %v", userID, err)
	}
	pipe, err := newPipeWithStore(&clientCfg, app.RoleClient, testLogger{}, store)
	if err != nil {
		t.Fatalf("client pipe %s: %v", userID, err)
	}
	secured, err := wrapEncryptionForUser(pipe, key, app.RoleClient, userID, testLogger{})
	if err != nil {
		t.Fatalf("client encryption %s: %v", userID, err)
	}
	mux := tunnel.New(newTransport(secured), testLogger{}, tunnel.Config{
		FlushThreshold: 12000,
		FlushInterval:  5 * time.Millisecond,
		UserID:         userID,
		ExitNodeID:     "42",
	})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	if err := mux.Start(ctx); err != nil {
		cancel()
		t.Fatalf("client mux start %s: %v", userID, err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = mux.Stop(stopCtx)
		cancel()
	})
	return mux
}

func roundTrip(t *testing.T, mux *tunnel.TunnelMultiplexer, payload []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stream, err := mux.OpenStream(ctx, map[string]any{"host": "example.com", "port": 443})
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(30 * time.Second))

	writeErr := make(chan error, 1)
	go func() {
		_, err := stream.Write(payload)
		writeErr <- err
	}()
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(stream, got); err != nil {
		t.Fatalf("read echo: %v", err)
	}
	if err := <-writeErr; err != nil {
		t.Fatalf("write: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("echo mismatch: got %d bytes, want %d", len(got), len(payload))
	}
}

func TestMultiuserIsolatesEveryUser(t *testing.T) {
	cfg := testConfig("")
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	store := newFakeStore(cfg.Bucket, false)

	registry := auth.NewRegistry()
	keys := map[string]string{"alice": "alice-key", "bob": "bob-key"}
	for _, user := range []string{"alice", "bob"} {
		if err := registry.Upsert(auth.UserSpec{
			UserID:             user,
			Enabled:            true,
			EncryptionPassword: keys[user],
		}); err != nil {
			t.Fatal(err)
		}
	}

	serverCfg := cfg
	serverCfg.Multiuser = true
	srv := newMultiServer(serverCfg, testLogger{}, registry, "", store, app.Values{
		"mux_flush_ms":        5,
		"mux_flush_threshold": 12000,
	})
	srv.SetExitNodeID("42")
	srv.SetSessionHandler(echoAllStreams)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("server start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = srv.Stop(stopCtx)
	})

	waitUntil(t, 10*time.Second, "two user sessions", func() bool {
		return srv.SessionCount() == 2
	})

	for _, user := range []string{"alice", "bob"} {
		mux := newClientPipe(t, cfg, store, user, keys[user])
		roundTrip(t, mux, []byte("payload-"+user))
	}

	for _, user := range []string{"alice", "bob"} {
		if !store.recorded(s3.UserPrefix(cfg.TunnelID, user) + "c2s/") {
			t.Fatalf("no c2s objects for %s", user)
		}
		if !store.recorded(s3.UserPrefix(cfg.TunnelID, user) + "s2c/") {
			t.Fatalf("no s2c objects for %s", user)
		}
	}
}

func TestSubscriptionAndExitConfigsShareTheRouteBucket(t *testing.T) {
	params := app.RouteParams{
		RouteID:    11,
		RouteName:  "vk",
		UserID:     "alice",
		ExitNodeID: "2",
		Domain:     "https://hb.ru-msk.vkcloud-storage.ru",
		Secrets: map[string]string{
			"bucket":              BucketFor("route-11"),
			"tunnel_id":           "4f7c1a9b2e80",
			"encryption_password": "pw",
		},
		Transport: json.RawMessage(`{"access_key":"ak","secret_key":"sk","endpoint":"hb.ru-msk.vkcloud-storage.ru","bucket":"` + BucketFor("route-11") + `","tunnel_id":"4f7c1a9b2e80"}`),
	}

	clientSettings, err := buildSubscriptionConfig(params)
	if err != nil {
		t.Fatalf("subscription config: %v", err)
	}
	serverSettings, err := buildServerConfig(params)
	if err != nil {
		t.Fatalf("server config: %v", err)
	}
	if clientSettings.Type != kind || serverSettings.Type != kind {
		t.Fatalf("types = %q/%q", clientSettings.Type, serverSettings.Type)
	}

	var clientCfg, serverCfg Config
	if err := json.Unmarshal(clientSettings.Transport, &clientCfg); err != nil {
		t.Fatalf("decode client transport: %v", err)
	}
	if err := json.Unmarshal(serverSettings.Transport, &serverCfg); err != nil {
		t.Fatalf("decode server transport: %v", err)
	}

	if clientCfg.Bucket != BucketFor("route-11") || serverCfg.Bucket != clientCfg.Bucket {
		t.Fatalf("bucket = %q/%q, want the same %q", clientCfg.Bucket, serverCfg.Bucket, BucketFor("route-11"))
	}
	if clientCfg.TunnelID != "4f7c1a9b2e80" || serverCfg.TunnelID != clientCfg.TunnelID {
		t.Fatalf("tunnel ids = %q/%q", clientCfg.TunnelID, serverCfg.TunnelID)
	}
	if clientCfg.AccessKey != "ak" || clientCfg.SecretKey != "sk" {
		t.Fatalf("credentials lost: %+v", clientCfg)
	}
	if clientCfg.UserID != "alice" {
		t.Fatalf("client user = %q", clientCfg.UserID)
	}
	if !serverCfg.Multiuser || serverCfg.UserID != "" {
		t.Fatalf("server multiuser=%v user=%q", serverCfg.Multiuser, serverCfg.UserID)
	}
	if clientSettings.EncryptionPassword != "pw" || serverSettings.EncryptionPassword != "pw" {
		t.Fatalf("encryption password was not propagated")
	}
}
