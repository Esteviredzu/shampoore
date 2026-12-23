package silo

import (
	"errors"
	"fmt"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/provider/s3"
)

const (
	maxAllowedFileSizeKB = s3.MaxAllowedFileSizeKB

	kind = "silo"
)

type Config struct {
	Endpoint  string `json:"endpoint"`
	AccessKey string `json:"access_key"`
	SecretKey string `json:"secret_key"`
	Bucket    string `json:"bucket"`
	UseSSL    bool   `json:"use_ssl"`
	TunnelID  string `json:"tunnel_id"`

	UTLSProfile string `json:"utls_profile,omitempty"`

	UserID string `json:"user_id,omitempty"`

	Multiuser bool            `json:"multiuser,omitempty"`
	Users     []auth.UserSpec `json:"users,omitempty"`

	EncryptionPassword string `json:"encryption_password,omitempty"`

	MinFileSizeKB  int `json:"min_file_size_kb"`
	MaxFileSizeKB  int `json:"max_file_size_kb"`
	FlushMs        int `json:"flush_ms"`
	PollIntervalMs int `json:"poll_interval_ms"`

	BatchWindowMs    int   `json:"batch_window_ms,omitempty"`
	UploadWorkers    int   `json:"upload_workers,omitempty"`
	FetchWorkers     int   `json:"fetch_workers,omitempty"`
	FetchWindow      int   `json:"fetch_window,omitempty"`
	DeleteBatch      int   `json:"delete_batch,omitempty"`
	DeleteFlushMs    int   `json:"delete_flush_ms,omitempty"`
	DeleteOnRead     *bool `json:"delete_on_read,omitempty"`
	ObjectTTLSeconds int   `json:"object_ttl_s,omitempty"`
	MaxBucketMB      int   `json:"max_bucket_mb,omitempty"`
	SweepIntervalMs  int   `json:"sweep_interval_ms,omitempty"`
	BundleMessages   *bool `json:"bundle_messages,omitempty"`

	HeaderMode       string `json:"header_mode,omitempty"`
	Region           string `json:"region,omitempty"`
	BucketLookup     string `json:"bucket_lookup,omitempty"`
	HTTP2            bool   `json:"http2,omitempty"`
	RequestTimeoutMs int    `json:"request_timeout_ms,omitempty"`
}

func DefaultConfig() Config {
	return configFromEngine(s3.DefaultConfig())
}

func (c *Config) Validate() error {
	if c.Endpoint == "" {
		return errors.New("silo: endpoint is required")
	}
	if c.AccessKey == "" || c.SecretKey == "" {
		return errors.New("silo: access_key and secret_key are required")
	}
	if c.Bucket == "" {
		return errors.New("silo: bucket is required")
	}
	if c.TunnelID == "" {
		c.TunnelID = "default"
	}
	userID, err := sanitizeUserID(c.UserID)
	if err != nil {
		return err
	}
	c.UserID = userID
	if c.EncryptionPassword != "" && strings.TrimSpace(c.EncryptionPassword) == "" {
		return errors.New("silo: encryption_password must not be blank")
	}

	engineCfg := engineConfig(c)
	if err := engineCfg.ValidateWith(Profile()); err != nil {
		return fmt.Errorf("silo: %v", strings.TrimPrefix(err.Error(), "silo: "))
	}

	c.MinFileSizeKB = engineCfg.MinFileSizeKB
	c.MaxFileSizeKB = engineCfg.MaxFileSizeKB
	c.FlushMs = engineCfg.FlushMs
	c.PollIntervalMs = engineCfg.PollIntervalMs
	return nil
}
