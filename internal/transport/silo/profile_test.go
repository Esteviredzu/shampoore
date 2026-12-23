package silo

import (
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/provider/s3"
)

func TestProfileIsTheFastPipeline(t *testing.T) {
	p := Profile()
	if p.Name != "silo" {
		t.Fatalf("profile name = %q", p.Name)
	}

	if p.ASAPFlush {
		t.Fatal("silo must batch live traffic, not commit on queue drain")
	}
	if p.BatchWindowMs != 25 {
		t.Fatalf("batch window = %d ms, want 25", p.BatchWindowMs)
	}

	if p.MinObjectKB != 256 || p.MaxObjectKB != 512 {
		t.Fatalf("object sizes = %d..%d KB", p.MinObjectKB, p.MaxObjectKB)
	}

	if p.UploadWorkers != 3 || p.FetchWorkers != 6 || p.FetchWindow != 16 {
		t.Fatalf("workers = upload %d / fetch %d / window %d",
			p.UploadWorkers, p.FetchWorkers, p.FetchWindow)
	}

	if p.PollIntervalMs != 50 || p.MinPollIntervalMs != 40 {
		t.Fatalf("poll interval = %d ms (floor %d)", p.PollIntervalMs, p.MinPollIntervalMs)
	}
	if p.PollBurstPolls != 20 || p.PollBurstFloor != 10*time.Millisecond {
		t.Fatalf("burst = %d x %s", p.PollBurstPolls, p.PollBurstFloor)
	}
	if p.QuietPollAfter != 30*time.Second {
		t.Fatalf("quiet poll after = %s", p.QuietPollAfter)
	}

	if p.DeleteBatch != 500 || p.DeleteFlushMs != 200 || !p.DeleteOnRead {
		t.Fatalf("delete = batch %d / %d ms / on read %v",
			p.DeleteBatch, p.DeleteFlushMs, p.DeleteOnRead)
	}
	if p.ObjectTTL != 60*time.Second {
		t.Fatalf("object TTL = %s, want 60s", p.ObjectTTL)
	}

	if !p.Predictable() || p.SpeculativeFetches != 3 {
		t.Fatalf("speculative read = %d fetches (predictable %v)",
			p.SpeculativeFetches, p.Predictable())
	}
	if p.KeySeq == nil || p.ParseKeySeq == nil {
		t.Fatal("silo must use the sequential key layout")
	}
	if key := p.KeySeq("default/c2s/", 7); key != s3.SeqKeyLayout("default/c2s/", 7) {
		t.Fatalf("key layout = %q", key)
	}
}

func TestLegacyPollIntervalGetsTheNewFloor(t *testing.T) {
	cfg := testSiloConfig("bucket", "")
	cfg.PollIntervalMs = 10
	if err := cfg.Validate(); err != nil {
		t.Fatalf("legacy poll interval rejected: %v", err)
	}
	if cfg.PollIntervalMs != 40 {
		t.Fatalf("poll interval = %d, want the 40 ms profile floor", cfg.PollIntervalMs)
	}

	tuned := testSiloConfig("bucket", "")
	tuned.PollIntervalMs = 120
	if err := tuned.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if tuned.PollIntervalMs != 120 {
		t.Fatalf("poll interval = %d, want the configured 120", tuned.PollIntervalMs)
	}
}
