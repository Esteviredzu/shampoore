package vks3

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/provider/s3"
)

const (
	kind = "vks3"

	DefaultEndpoint = "hb.ru-msk.vkcloud-storage.ru"

	DefaultRegion = "ru-msk"

	bucketPrefix = "media-cache-"

	bucketHashBytes = 6
)

type Config struct {
	Endpoint  string `json:"endpoint"`
	AccessKey string `json:"access_key"`
	SecretKey string `json:"secret_key"`
	Bucket    string `json:"bucket"`
	Region    string `json:"region,omitempty"`
	UseSSL    bool   `json:"use_ssl"`
	TunnelID  string `json:"tunnel_id"`

	UTLSProfile string `json:"utls_profile,omitempty"`
	UserID      string `json:"user_id,omitempty"`

	Multiuser bool            `json:"multiuser,omitempty"`
	Users     []auth.UserSpec `json:"users,omitempty"`

	EncryptionPassword string `json:"encryption_password,omitempty"`

	MinFileSizeKB    int   `json:"min_file_size_kb,omitempty"`
	MaxFileSizeKB    int   `json:"max_file_size_kb,omitempty"`
	BatchWindowMs    int   `json:"batch_window_ms,omitempty"`
	PollIntervalMs   int   `json:"poll_interval_ms,omitempty"`
	UploadWorkers    int   `json:"upload_workers,omitempty"`
	FetchWorkers     int   `json:"fetch_workers,omitempty"`
	FetchWindow      int   `json:"fetch_window,omitempty"`
	DeleteBatch      int   `json:"delete_batch,omitempty"`
	DeleteFlushMs    int   `json:"delete_flush_ms,omitempty"`
	ObjectTTLSeconds int   `json:"object_ttl_s,omitempty"`
	MaxBucketMB      int   `json:"max_bucket_mb,omitempty"`
	HTTP2            *bool `json:"http2,omitempty"`
}

func DefaultConfig() Config {
	return Config{
		Endpoint:      DefaultEndpoint,
		Region:        DefaultRegion,
		UseSSL:        true,
		TunnelID:      "default",
		MinFileSizeKB: 128,
		MaxFileSizeKB: 1024,
	}
}

func Profile() s3.Profile {
	p := s3.DefaultProfile()
	p.Name = "vks3"
	p.MinObjectKB = 128
	p.MaxObjectKB = 1024
	p.FlushMs = 35
	p.BatchWindowMs = 35
	p.ASAPFlush = false
	p.UploadWorkers = 6
	p.FetchWorkers = 12
	p.FetchWindow = 24
	p.PollIntervalMs = 40
	p.MinPollIntervalMs = 40
	p.PollBurstPolls = 25
	p.PollBurstFloor = 10 * time.Millisecond
	p.QuietPollAfter = 45 * time.Second
	p.SpeculativeFetches = 3
	p.KeySeq = s3.SeqKeyLayout
	p.ParseKeySeq = s3.ParseSeqKey
	p.DeleteBatch = 500
	p.DeleteFlushMs = 200
	p.DeleteOnRead = true
	p.BundleMessages = true
	p.ObjectTTL = 30 * time.Second
	p.MaxBucketBytes = 128 << 20
	p.SweepEvery = 30 * time.Second
	p.RequestTimeout = 15 * time.Second
	p.HeaderMode = s3.HeaderModeSDK
	p.BucketLookup = s3.LookupAuto
	p.HTTP2 = true
	return p
}

func normalizeEndpoint(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if i := strings.Index(raw, "://"); i >= 0 {
		raw = raw[i+3:]
	}
	raw = strings.TrimSuffix(raw, "/")

	return strings.Trim(raw, "[]")
}

func BucketFor(tunnelID string) string {
	ns := strings.Trim(strings.TrimSpace(tunnelID), "/")
	if ns == "" {
		ns = "default"
	}
	sum := sha256.Sum256([]byte("shampoore-s3:" + ns))
	return bucketPrefix + hex.EncodeToString(sum[:bucketHashBytes])
}

func ValidBucketName(name string) bool {
	if len(name) < 3 || len(name) > 63 {
		return false
	}
	if strings.HasPrefix(name, "-") || strings.HasSuffix(name, "-") {
		return false
	}
	if strings.Contains(name, "..") || strings.Contains(name, ".-") || strings.Contains(name, "-.") {
		return false
	}
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= '0' && r <= '9':
		case r == '-', r == '.':
		default:
			return false
		}
	}
	return true
}

func (c *Config) Validate() error {

	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(c.Endpoint)), "http://") {
		c.UseSSL = false
	}
	c.Endpoint = normalizeEndpoint(c.Endpoint)
	if c.Endpoint == "" {
		c.Endpoint = DefaultEndpoint
	}
	if c.AccessKey == "" || c.SecretKey == "" {
		return errors.New("vks3: access_key and secret_key are required")
	}
	if c.TunnelID == "" {
		c.TunnelID = "default"
	}
	userID, err := s3.SanitizeUserID(c.UserID)
	if err != nil {
		return fmt.Errorf("vks3: %w", err)
	}
	c.UserID = userID
	if strings.TrimSpace(c.EncryptionPassword) == "" && c.EncryptionPassword != "" {
		return errors.New("vks3: encryption_password must not be blank")
	}
	c.Bucket = strings.ToLower(strings.TrimSpace(c.Bucket))
	if c.Bucket == "" {
		c.Bucket = BucketFor(c.TunnelID)
	}
	if !ValidBucketName(c.Bucket) {
		return fmt.Errorf("vks3: invalid bucket name %q", c.Bucket)
	}
	if c.Region == "" {
		c.Region = DefaultRegion
	}

	engineCfg := engineConfig(c)
	if err := engineCfg.ValidateWith(Profile()); err != nil {
		return fmt.Errorf("vks3: %v", strings.TrimPrefix(err.Error(), "vks3: "))
	}
	if c.MinFileSizeKB <= 0 {
		c.MinFileSizeKB = engineCfg.MinFileSizeKB
	}
	if c.MaxFileSizeKB <= 0 {
		c.MaxFileSizeKB = engineCfg.MaxFileSizeKB
	}
	if c.BatchWindowMs <= 0 {
		c.BatchWindowMs = engineCfg.BatchWindowMs
	}
	if c.PollIntervalMs <= 0 {
		c.PollIntervalMs = engineCfg.PollIntervalMs
	}
	if c.ObjectTTLSeconds <= 0 {
		c.ObjectTTLSeconds = int(Profile().ObjectTTL / time.Second)
	}
	if c.MaxBucketMB <= 0 {
		c.MaxBucketMB = int(Profile().MaxBucketBytes >> 20)
	}
	return nil
}

func engineConfig(c *Config) s3.Config {
	cfg := s3.Config{
		Endpoint:         c.Endpoint,
		AccessKey:        c.AccessKey,
		SecretKey:        c.SecretKey,
		Bucket:           c.Bucket,
		UseSSL:           c.UseSSL,
		TunnelID:         c.TunnelID,
		UserID:           c.UserID,
		UTLSProfile:      c.UTLSProfile,
		MinFileSizeKB:    c.MinFileSizeKB,
		MaxFileSizeKB:    c.MaxFileSizeKB,
		BatchWindowMs:    c.BatchWindowMs,
		PollIntervalMs:   c.PollIntervalMs,
		UploadWorkers:    c.UploadWorkers,
		FetchWorkers:     c.FetchWorkers,
		FetchWindow:      c.FetchWindow,
		DeleteBatch:      c.DeleteBatch,
		DeleteFlushMs:    c.DeleteFlushMs,
		ObjectTTLSeconds: c.ObjectTTLSeconds,
		MaxBucketMB:      c.MaxBucketMB,
		Region:           c.Region,
		HeaderMode:       s3.HeaderModeSDK,
		BucketLookup:     s3.LookupAuto,
	}
	cfg.UseSSL = c.UseSSL
	if c.HTTP2 != nil {
		cfg.HTTP2 = *c.HTTP2
	}

	profile := Profile()
	if cfg.ObjectTTLSeconds <= 0 {
		cfg.ObjectTTLSeconds = int(profile.ObjectTTL / time.Second)
	}
	if cfg.MaxBucketMB <= 0 {
		cfg.MaxBucketMB = int(profile.MaxBucketBytes >> 20)
	}
	return cfg
}
