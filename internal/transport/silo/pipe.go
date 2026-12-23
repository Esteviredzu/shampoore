package silo

import (
	"time"

	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/provider/s3"
)

type Pipe = s3.Pipe

func Profile() s3.Profile {
	p := s3.DefaultProfile()
	p.Name = "silo"

	p.ASAPFlush = false
	p.BatchWindowMs = 25

	p.UploadWorkers = 3
	p.FetchWorkers = 6
	p.FetchWindow = 16

	p.PollIntervalMs = 50
	p.MinPollIntervalMs = 40
	p.PollBurstPolls = 20
	p.PollBurstFloor = 10 * time.Millisecond
	p.QuietPollAfter = 30 * time.Second

	p.DeleteBatch = 500
	p.DeleteFlushMs = 200
	p.DeleteOnRead = true
	p.ObjectTTL = 60 * time.Second

	p.KeySeq = s3.SeqKeyLayout
	p.ParseKeySeq = s3.ParseSeqKey
	p.SpeculativeFetches = 3

	return p
}

func NewPipe(cfg *Config, role string, logger logging.ContextLogger) (*Pipe, error) {
	return newPipeWithStoreAndProfile(cfg, role, logger, nil, Profile())
}

func newPipeWithStore(cfg *Config, role string, logger logging.ContextLogger, store s3.Store) (*Pipe, error) {
	return newPipeWithStoreAndProfile(cfg, role, logger, store, Profile())
}

func newPipeWithStoreAndProfile(
	cfg *Config,
	role string,
	logger logging.ContextLogger,
	store s3.Store,
	profile s3.Profile,
) (*Pipe, error) {
	engineCfg := engineConfig(cfg)
	write, read := buildPrefixes(cfg, role)
	return s3.New(s3.Options{
		Config:      engineCfg,
		Profile:     profile,
		Role:        role,
		WritePrefix: write,
		ReadPrefix:  read,
		SessionID:   cfg.TunnelID,
		Logger:      logger,
		Store:       store,
	})
}

func engineConfig(cfg *Config) s3.Config {
	out := s3.Config{
		Endpoint:         cfg.Endpoint,
		AccessKey:        cfg.AccessKey,
		SecretKey:        cfg.SecretKey,
		Bucket:           cfg.Bucket,
		UseSSL:           cfg.UseSSL,
		TunnelID:         cfg.TunnelID,
		UserID:           cfg.UserID,
		UTLSProfile:      cfg.UTLSProfile,
		MinFileSizeKB:    cfg.MinFileSizeKB,
		MaxFileSizeKB:    cfg.MaxFileSizeKB,
		FlushMs:          cfg.FlushMs,
		PollIntervalMs:   cfg.PollIntervalMs,
		BatchWindowMs:    cfg.BatchWindowMs,
		UploadWorkers:    cfg.UploadWorkers,
		FetchWorkers:     cfg.FetchWorkers,
		FetchWindow:      cfg.FetchWindow,
		DeleteBatch:      cfg.DeleteBatch,
		DeleteFlushMs:    cfg.DeleteFlushMs,
		DeleteOnRead:     cfg.DeleteOnRead,
		ObjectTTLSeconds: cfg.ObjectTTLSeconds,
		MaxBucketMB:      cfg.MaxBucketMB,
		SweepIntervalMs:  cfg.SweepIntervalMs,
		BundleMessages:   cfg.BundleMessages,
		HeaderMode:       s3.HeaderMode(cfg.HeaderMode),
		Region:           cfg.Region,
		BucketLookup:     s3.BucketLookup(cfg.BucketLookup),
		HTTP2:            cfg.HTTP2,
		RequestTimeoutMs: cfg.RequestTimeoutMs,
	}
	return out
}

func configFromEngine(cfg s3.Config) Config {
	out := Config{
		Endpoint:         cfg.Endpoint,
		AccessKey:        cfg.AccessKey,
		SecretKey:        cfg.SecretKey,
		Bucket:           cfg.Bucket,
		UseSSL:           cfg.UseSSL,
		TunnelID:         cfg.TunnelID,
		UserID:           cfg.UserID,
		UTLSProfile:      cfg.UTLSProfile,
		MinFileSizeKB:    cfg.MinFileSizeKB,
		MaxFileSizeKB:    cfg.MaxFileSizeKB,
		FlushMs:          cfg.FlushMs,
		PollIntervalMs:   cfg.PollIntervalMs,
		BatchWindowMs:    cfg.BatchWindowMs,
		UploadWorkers:    cfg.UploadWorkers,
		FetchWorkers:     cfg.FetchWorkers,
		FetchWindow:      cfg.FetchWindow,
		DeleteBatch:      cfg.DeleteBatch,
		DeleteFlushMs:    cfg.DeleteFlushMs,
		DeleteOnRead:     cfg.DeleteOnRead,
		ObjectTTLSeconds: cfg.ObjectTTLSeconds,
		MaxBucketMB:      cfg.MaxBucketMB,
		SweepIntervalMs:  cfg.SweepIntervalMs,
		BundleMessages:   cfg.BundleMessages,
		HeaderMode:       string(cfg.HeaderMode),
		Region:           cfg.Region,
		BucketLookup:     string(cfg.BucketLookup),
		HTTP2:            cfg.HTTP2,
		RequestTimeoutMs: cfg.RequestTimeoutMs,
	}
	return out
}

type StoreAlias = s3.Store
