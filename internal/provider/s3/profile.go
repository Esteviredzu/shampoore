package s3

import (
	"strings"
	"time"
)

type Profile struct {
	Name string

	MinObjectKB int
	MaxObjectKB int

	FlushMs       int
	BatchWindowMs int

	ASAPFlush bool

	UploadWorkers int
	FetchWorkers  int
	FetchWindow   int

	PollIntervalMs int

	MinPollIntervalMs int

	PollBurstPolls int
	PollBurstFloor time.Duration
	QuietPollAfter time.Duration

	SpeculativeFetches int

	KeySeq      func(prefix string, seq uint64) string
	ParseKeySeq func(prefix, key string) (uint64, bool)

	DeleteBatch   int
	DeleteFlushMs int
	DeleteOnRead  bool

	BundleMessages bool

	ObjectTTL      time.Duration
	MaxBucketBytes int64
	SweepEvery     time.Duration

	RequestTimeout time.Duration

	HeaderMode   HeaderMode
	Region       string
	BucketLookup BucketLookup
	HTTP2        bool

	KeyLayout func(prefix string, seq uint64, rnd uint64) string
}

func DefaultProfile() Profile {
	return Profile{
		Name:           "s3",
		MinObjectKB:    256,
		MaxObjectKB:    512,
		FlushMs:        50,
		BatchWindowMs:  50,
		ASAPFlush:      true,
		UploadWorkers:  1,
		FetchWorkers:   1,
		FetchWindow:    1,
		PollIntervalMs: DefaultPollIntervalMs,
		DeleteBatch:    1,
		DeleteFlushMs:  500,
		DeleteOnRead:   true,
		BundleMessages: true,
		SweepEvery:     60 * time.Second,
		RequestTimeout: 15 * time.Second,
		HeaderMode:     HeaderModeSDK,
		BucketLookup:   LookupAuto,
	}
}

func (p Profile) nameOrDefault() string {
	if name := strings.TrimSpace(p.Name); name != "" {
		return name
	}
	return "s3"
}

func (p Profile) batchWindow(flushMs int) time.Duration {
	if p.BatchWindowMs > 0 {
		return time.Duration(p.BatchWindowMs) * time.Millisecond
	}
	if flushMs > 0 {
		return time.Duration(flushMs) * time.Millisecond
	}
	return 50 * time.Millisecond
}

func (p Profile) deleteBatch() int {
	if p.DeleteBatch > 0 {
		return p.DeleteBatch
	}
	return 1
}

func (p Profile) keyLayout(prefix string, seq, rnd uint64) string {
	if p.KeySeq != nil {
		return p.KeySeq(prefix, seq)
	}
	if p.KeyLayout != nil {
		return p.KeyLayout(prefix, seq, rnd)
	}
	return defaultKeyLayout(prefix, seq, rnd)
}

func (p Profile) minPollInterval() time.Duration {
	ms := p.MinPollIntervalMs
	if ms <= 0 {
		ms = MinAllowedPollIntervalMs
	}
	return time.Duration(ms) * time.Millisecond
}

func (p Profile) Predictable() bool {
	return p.KeySeq != nil && p.ParseKeySeq != nil && p.SpeculativeFetches > 0
}
