package s3

import (
	"fmt"
	"strings"
	"time"
)

const (
	Engine = "sobj"

	MaxAllowedFileSizeKB = 8192

	MinAllowedPollIntervalMs = 100

	DefaultPollIntervalMs = 250

	MaxPollIntervalMs = 1000

	maxDeleteBatch = 1000
)

type HeaderMode string

const (
	HeaderModeSDK HeaderMode = "sdk"

	HeaderModeBrowser HeaderMode = "browser"
)

type BucketLookup string

const (
	LookupAuto    BucketLookup = "auto"
	LookupPath    BucketLookup = "path"
	LookupVirtual BucketLookup = "virtual"
)

type Config struct {
	Endpoint  string `json:"endpoint"`
	AccessKey string `json:"access_key"`
	SecretKey string `json:"secret_key"`
	Bucket    string `json:"bucket"`
	UseSSL    bool   `json:"use_ssl"`
	TunnelID  string `json:"tunnel_id"`

	UserID string `json:"user_id,omitempty"`

	UTLSProfile string `json:"utls_profile,omitempty"`

	MinFileSizeKB  int `json:"min_file_size_kb"`
	MaxFileSizeKB  int `json:"max_file_size_kb"`
	FlushMs        int `json:"flush_ms"`
	PollIntervalMs int `json:"poll_interval_ms"`

	BatchWindowMs int `json:"batch_window_ms,omitempty"`

	UploadWorkers int `json:"upload_workers,omitempty"`
	FetchWorkers  int `json:"fetch_workers,omitempty"`
	FetchWindow   int `json:"fetch_window,omitempty"`

	DeleteBatch      int   `json:"delete_batch,omitempty"`
	DeleteFlushMs    int   `json:"delete_flush_ms,omitempty"`
	DeleteOnRead     *bool `json:"delete_on_read,omitempty"`
	ObjectTTLSeconds int   `json:"object_ttl_s,omitempty"`
	MaxBucketMB      int   `json:"max_bucket_mb,omitempty"`
	SweepIntervalMs  int   `json:"sweep_interval_ms,omitempty"`

	BundleMessages *bool `json:"bundle_messages,omitempty"`

	HeaderMode   HeaderMode   `json:"header_mode,omitempty"`
	Region       string       `json:"region,omitempty"`
	BucketLookup BucketLookup `json:"bucket_lookup,omitempty"`
	HTTP2        bool         `json:"http2,omitempty"`

	RequestTimeoutMs int `json:"request_timeout_ms,omitempty"`
}

func DefaultConfig() Config {
	return Config{
		Endpoint:       "s3.example.com",
		Bucket:         "shampoore-tunnel",
		UseSSL:         true,
		TunnelID:       "default",
		MinFileSizeKB:  256,
		MaxFileSizeKB:  512,
		FlushMs:        50,
		PollIntervalMs: DefaultPollIntervalMs,
	}
}

func (c *Config) Validate() error { return c.ValidateWith(DefaultProfile()) }

func (c *Config) ValidateWith(p Profile) error {
	name := p.nameOrDefault()
	fail := func(format string, args ...any) error {
		return fmt.Errorf("%s: %s", name, fmt.Sprintf(format, args...))
	}

	if c.Endpoint == "" {
		return fail("endpoint is required")
	}
	if c.AccessKey == "" || c.SecretKey == "" {
		return fail("access_key and secret_key are required")
	}
	if c.Bucket == "" {
		return fail("bucket is required")
	}
	if c.TunnelID == "" {
		c.TunnelID = "default"
	}

	if c.MinFileSizeKB <= 0 {
		c.MinFileSizeKB = p.MinObjectKB
	}
	if c.MaxFileSizeKB <= 0 {
		c.MaxFileSizeKB = p.MaxObjectKB
	}
	if c.MaxFileSizeKB < c.MinFileSizeKB {
		return fail("invalid file size bounds (min=%d KB, max=%d KB)", c.MinFileSizeKB, c.MaxFileSizeKB)
	}
	if c.MaxFileSizeKB > MaxAllowedFileSizeKB {
		return fail("max_file_size_kb %d exceeds the %d KB limit", c.MaxFileSizeKB, MaxAllowedFileSizeKB)
	}

	if c.FlushMs <= 0 {
		c.FlushMs = p.FlushMs
	}
	if c.FlushMs <= 0 {
		c.FlushMs = 50
	}
	if c.BatchWindowMs <= 0 {
		c.BatchWindowMs = p.BatchWindowMs
	}
	if c.BatchWindowMs <= 0 {
		c.BatchWindowMs = c.FlushMs
	}
	if c.PollIntervalMs <= 0 {
		c.PollIntervalMs = p.PollIntervalMs
	}
	if c.PollIntervalMs <= 0 {
		c.PollIntervalMs = DefaultPollIntervalMs
	}
	if floor := p.minPollInterval(); c.PollIntervalMs < int(floor/time.Millisecond) {
		c.PollIntervalMs = int(floor / time.Millisecond)
	}

	if c.UploadWorkers <= 0 {
		c.UploadWorkers = p.UploadWorkers
	}
	if c.UploadWorkers <= 0 {
		c.UploadWorkers = 1
	}
	if c.FetchWorkers <= 0 {
		c.FetchWorkers = p.FetchWorkers
	}
	if c.FetchWorkers <= 0 {
		c.FetchWorkers = 1
	}
	if c.FetchWindow <= 0 {
		c.FetchWindow = p.FetchWindow
	}
	if c.FetchWindow <= 0 {
		c.FetchWindow = c.FetchWorkers
	}

	if c.DeleteBatch <= 0 {
		c.DeleteBatch = p.DeleteBatch
	}
	if c.DeleteBatch <= 0 {
		c.DeleteBatch = 1
	}
	if c.DeleteBatch > maxDeleteBatch {
		c.DeleteBatch = maxDeleteBatch
	}
	if c.DeleteFlushMs <= 0 {
		c.DeleteFlushMs = p.DeleteFlushMs
	}
	if c.DeleteFlushMs <= 0 {
		c.DeleteFlushMs = 500
	}
	if c.DeleteOnRead == nil {
		v := p.DeleteOnRead
		c.DeleteOnRead = &v
	}
	if c.BundleMessages == nil {
		v := p.BundleMessages
		c.BundleMessages = &v
	}
	if c.SweepIntervalMs <= 0 {
		c.SweepIntervalMs = int(p.SweepEvery / 1e6)
	}
	if c.SweepIntervalMs <= 0 {
		c.SweepIntervalMs = 60_000
	}
	if c.RequestTimeoutMs <= 0 {
		c.RequestTimeoutMs = int(p.RequestTimeout / 1e6)
	}
	if c.RequestTimeoutMs <= 0 {
		c.RequestTimeoutMs = 15_000
	}
	if c.ObjectTTLSeconds < 0 {
		return fail("object_ttl_s must not be negative")
	}
	if c.MaxBucketMB < 0 {
		return fail("max_bucket_mb must not be negative")
	}
	if c.HeaderMode == "" {
		c.HeaderMode = p.HeaderMode
	}
	switch strings.ToLower(strings.TrimSpace(string(c.HeaderMode))) {
	case "", "sdk":
		c.HeaderMode = HeaderModeSDK
	case "browser":
		c.HeaderMode = HeaderModeBrowser
	default:
		return fail("unknown header_mode %q", c.HeaderMode)
	}
	if c.Region == "" {
		c.Region = p.Region
	}
	if c.BucketLookup == "" {
		c.BucketLookup = p.BucketLookup
	}
	switch strings.ToLower(strings.TrimSpace(string(c.BucketLookup))) {
	case "", "auto":
		c.BucketLookup = LookupAuto
	case "path", "path-style":
		c.BucketLookup = LookupPath
	case "virtual", "virtual-hosted", "vhost":
		c.BucketLookup = LookupVirtual
	default:
		return fail("unknown bucket_lookup %q", c.BucketLookup)
	}

	c.HTTP2 = c.HTTP2 || p.HTTP2
	c.UTLSProfile = strings.TrimSpace(c.UTLSProfile)
	return nil
}

func (c *Config) deleteOnRead() bool {
	if c.DeleteOnRead == nil {
		return true
	}
	return *c.DeleteOnRead
}

func (c *Config) bundleMessages() bool {
	if c.BundleMessages == nil {
		return true
	}
	return *c.BundleMessages
}

func (c *Config) objectTTL() int {
	return c.ObjectTTLSeconds
}

func (c *Config) maxBucketBytes() int64 {
	if c.MaxBucketMB <= 0 {
		return 0
	}
	return int64(c.MaxBucketMB) << 20
}

func (c *Config) requestTimeout() int {
	if c.RequestTimeoutMs <= 0 {
		return 15
	}
	return c.RequestTimeoutMs
}
