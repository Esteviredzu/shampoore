package s3

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/testutil/s3test"
)

func TestConfigNormalizesLegacyKnobs(t *testing.T) {
	cfg := DefaultConfig()
	cfg.AccessKey, cfg.SecretKey = "ak", "sk"
	cfg.PollIntervalMs = 10
	if err := cfg.Validate(); err != nil {
		t.Fatalf("legacy 10ms poll interval must stay buildable: %v", err)
	}
	if cfg.PollIntervalMs != MinAllowedPollIntervalMs {
		t.Fatalf("poll interval = %d, want the %d ms floor", cfg.PollIntervalMs, MinAllowedPollIntervalMs)
	}
	if cfg.UploadWorkers != 1 || cfg.FetchWorkers != 1 {
		t.Fatalf("default workers = %d/%d, want 1/1", cfg.UploadWorkers, cfg.FetchWorkers)
	}
	if cfg.DeleteBatch != 1 {
		t.Fatalf("default delete batch = %d, want the legacy 1-per-key", cfg.DeleteBatch)
	}
	if cfg.HeaderMode != HeaderModeSDK || cfg.BucketLookup != LookupAuto {
		t.Fatalf("default fingerprint = %q/%q", cfg.HeaderMode, cfg.BucketLookup)
	}
	if !cfg.deleteOnRead() || !cfg.bundleMessages() {
		t.Fatal("legacy defaults must delete on read and bundle frames")
	}
}

func TestConfigRejectsUnknownFingerprint(t *testing.T) {
	cfg := DefaultConfig()
	cfg.AccessKey, cfg.SecretKey = "ak", "sk"
	cfg.HeaderMode = "chrome"
	if err := cfg.Validate(); err == nil {
		t.Fatal("unknown header_mode was accepted")
	}
	if err := cfg.Validate(); err != nil && !strings.Contains(err.Error(), "s3:") {
		t.Fatalf("error is not attributed to the profile: %v", err)
	}
}

func TestConfigAppliesProfileDefaults(t *testing.T) {
	p := DefaultProfile()
	p.Name = "profile"
	p.MinObjectKB = 64
	p.MaxObjectKB = 128
	p.UploadWorkers = 4
	p.FetchWorkers = 8
	p.FetchWindow = 12
	p.DeleteBatch = 500
	p.DeleteFlushMs = 90
	p.PollIntervalMs = 120
	p.HeaderMode = HeaderModeBrowser
	p.BucketLookup = LookupPath
	p.Region = "ru-1"
	p.HTTP2 = true

	cfg := DefaultConfig()
	cfg.AccessKey, cfg.SecretKey = "ak", "sk"
	cfg.MinFileSizeKB = 0
	cfg.MaxFileSizeKB = 0
	cfg.FlushMs = 0
	cfg.PollIntervalMs = 0
	if err := cfg.ValidateWith(p); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if cfg.UploadWorkers != 4 || cfg.FetchWorkers != 8 || cfg.FetchWindow != 12 {
		t.Fatalf("workers = %d/%d/%d", cfg.UploadWorkers, cfg.FetchWorkers, cfg.FetchWindow)
	}
	if cfg.DeleteBatch != 500 || cfg.DeleteFlushMs != 90 {
		t.Fatalf("delete knobs = %d/%d", cfg.DeleteBatch, cfg.DeleteFlushMs)
	}
	if cfg.MinFileSizeKB != 64 || cfg.MaxFileSizeKB != 128 {
		t.Fatalf("object sizes = %d..%d", cfg.MinFileSizeKB, cfg.MaxFileSizeKB)
	}
	if cfg.PollIntervalMs != 120 {
		t.Fatalf("poll interval = %d", cfg.PollIntervalMs)
	}
	if cfg.HeaderMode != HeaderModeBrowser || cfg.BucketLookup != LookupPath || cfg.Region != "ru-1" || !cfg.HTTP2 {
		t.Fatalf("fingerprint = %+v", cfg)
	}
}

func TestObjectTTLAndQuotaFromConfig(t *testing.T) {
	cfg := DefaultConfig()
	cfg.AccessKey, cfg.SecretKey = "ak", "sk"
	cfg.ObjectTTLSeconds = 30
	cfg.MaxBucketMB = 64
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if got := cfg.objectTTL(); got != 30 {
		t.Fatalf("object TTL = %d", got)
	}
	if got := cfg.maxBucketBytes(); got != 64<<20 {
		t.Fatalf("bucket quota = %d", got)
	}
}

func TestKeyLayoutKeepsTheLegacyShape(t *testing.T) {
	key := defaultKeyLayout("default/c2s/", 1700000000000000000, 42)
	if key != "default/c2s/msg_1700000000000000000_42" {
		t.Fatalf("legacy key = %q", key)
	}
	segment := SegmentKeyLayout("default/c2s/", 1700000000000000000, 42)
	if !strings.HasPrefix(segment, "default/c2s/media/") || !strings.HasSuffix(segment, ".bin") {
		t.Fatalf("segment key = %q", segment)
	}
}

func TestRemoveObjectsFallsBackToPerKey(t *testing.T) {
	srv := s3test.New(t)
	for _, key := range []string{"a", "b", "c"} {
		if err := srvPut(t, srv, "bucket", key, []byte("x")); err != nil {
			t.Fatalf("seed %s: %v", key, err)
		}
	}

	cfg := DefaultConfig()
	cfg.Endpoint = srv.Endpoint()
	cfg.AccessKey, cfg.SecretKey = "minioadmin", "minioadmin"
	cfg.UseSSL = false
	store, err := NewStore(&cfg, DefaultProfile())
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := store.RemoveObjects(ctx, "bucket", []string{"a", "b", "c"}); err != nil {
		t.Fatalf("fallback delete: %v", err)
	}
	if n := srv.Count("bucket", ""); n != 0 {
		t.Fatalf("%d objects survived the fallback delete", n)
	}
}

func TestSDKTransportForcesIdentityEncoding(t *testing.T) {
	var gotEncoding, gotAgent string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotEncoding = r.Header.Get("Accept-Encoding")
		gotAgent = r.Header.Get("User-Agent")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	cfg := DefaultConfig()
	cfg.AccessKey, cfg.SecretKey = "ak", "sk"
	p := DefaultProfile()
	p.Name = "silo"
	tr := NewS3Transport(&cfg, p)
	req, err := http.NewRequest(http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := tr.RoundTrip(req)
	if err != nil {
		t.Fatalf("round trip: %v", err)
	}
	_ = resp.Body.Close()
	if gotEncoding != "identity" {
		t.Fatalf("Accept-Encoding = %q, want identity (the SDK parses XML itself)", gotEncoding)
	}
	if strings.Contains(strings.ToLower(gotAgent), "minio") || strings.Contains(gotAgent, "Mozilla") {
		t.Fatalf("SDK fingerprint leaked a vendor/browser UA %q", gotAgent)
	}
	if strings.HasPrefix(gotAgent, "go-http-client") {
		t.Fatalf("default Go UA leaked: %q", gotAgent)
	}
}

func TestBrowserHeaderModeKeepsTheBrowserAgent(t *testing.T) {
	var gotAgent string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAgent = r.Header.Get("User-Agent")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	cfg := DefaultConfig()
	cfg.AccessKey, cfg.SecretKey = "ak", "sk"
	cfg.HeaderMode = HeaderModeBrowser
	p := DefaultProfile()
	tr := NewS3Transport(&cfg, p)
	req, _ := http.NewRequest(http.MethodGet, srv.URL, nil)
	resp, err := tr.RoundTrip(req)
	if err != nil {
		t.Fatalf("round trip: %v", err)
	}
	_ = resp.Body.Close()
	if !strings.Contains(gotAgent, "Mozilla") {
		t.Fatalf("browser mode UA = %q", gotAgent)
	}
}

func TestStoresAreSharedPerEndpointAndCredentials(t *testing.T) {
	base := DefaultConfig()
	base.Endpoint, base.AccessKey, base.SecretKey = "s3.shared.test", "ak", "sk"
	p := DefaultProfile()

	a, err := NewStore(&base, p)
	if err != nil {
		t.Fatalf("first store: %v", err)
	}
	same := base
	b, err := NewStore(&same, p)
	if err != nil {
		t.Fatalf("second store: %v", err)
	}
	if a != b {
		t.Fatal("two pipes on the same endpoint built two clients")
	}

	other := base
	other.AccessKey = "other"
	c, err := NewStore(&other, p)
	if err != nil {
		t.Fatalf("other store: %v", err)
	}
	if c == a {
		t.Fatal("different credentials reused another endpoint's client")
	}

	browser := base
	browser.HeaderMode = HeaderModeBrowser
	d, err := NewStore(&browser, p)
	if err != nil {
		t.Fatalf("browser store: %v", err)
	}
	if d == a {
		t.Fatal("a different HTTP fingerprint reused the SDK client")
	}
}

func TestIsMissingRecognizesTheEngineSentinel(t *testing.T) {
	if !IsMissing(ErrNotFound) {
		t.Fatal("ErrNotFound was not recognized")
	}
	if IsMissing(errors.New("boom")) {
		t.Fatal("a generic error was treated as missing")
	}
}

func srvPut(t *testing.T, srv *s3test.Server, bucket, key string, data []byte) error {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Endpoint = srv.Endpoint()
	cfg.AccessKey, cfg.SecretKey = "minioadmin", "minioadmin"
	cfg.UseSSL = false
	store, err := NewStore(&cfg, DefaultProfile())
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := store.MakeBucket(ctx, bucket); err != nil {
		return err
	}
	return store.PutObject(ctx, bucket, key, data, "application/octet-stream")
}
