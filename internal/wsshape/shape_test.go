package wsshape

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestEmbeddedProfileParsesIntoDefaults(t *testing.T) {
	if len(Embedded()) == 0 {
		t.Fatal("embedded ws-shape.json is empty")
	}
	parsed, err := ParseBytes(Embedded())
	if err != nil {
		t.Fatalf("ParseBytes(Embedded()): %v", err)
	}
	def := Default()
	if parsed.Version != def.Version || parsed.Version != SupportedVersion {
		t.Fatalf("version = %d/%d", parsed.Version, def.Version)
	}
	if parsed.Frame != def.Frame {
		t.Fatalf("frame = %+v, want %+v", def.Frame, parsed.Frame)
	}
	if parsed.Batch != def.Batch {
		t.Fatalf("batch = %+v, want %+v", def.Batch, parsed.Batch)
	}
	if parsed.Pulse != def.Pulse {
		t.Fatalf("pulse = %+v, want %+v", def.Pulse, parsed.Pulse)
	}
	if parsed.Lifecycle != def.Lifecycle {
		t.Fatalf("lifecycle = %+v, want %+v", def.Lifecycle, parsed.Lifecycle)
	}
	if parsed.Decoy != def.Decoy {
		t.Fatalf("decoy = %+v, want %+v", def.Decoy, parsed.Decoy)
	}
	if parsed.Rate != def.Rate {
		t.Fatalf("rate = %+v, want %+v", parsed.Rate, def.Rate)
	}
	if !def.Padding.On() {
		t.Fatal("embedded padding must be enabled")
	}
	if def.Padding.MinTotalBytes != parsed.Padding.MinTotalBytes ||
		def.Padding.MaxExtraBytes != parsed.Padding.MaxExtraBytes ||
		def.Padding.SmallExtraBytes != parsed.Padding.SmallExtraBytes {
		t.Fatalf("padding = %+v, want %+v", def.Padding, parsed.Padding)
	}
	if def.Frame.MaxMessageBytes < def.Frame.MaxFrameBytes || def.Frame.MaxFrameBytes < def.Frame.HeaderBytes {
		t.Fatalf("frame invariants broken: %+v", def.Frame)
	}
	if def.Decoy.UplinkMaxBytes < def.Decoy.UplinkMinBytes {
		t.Fatalf("uplink range broken: %+v", def.Decoy)
	}
	if def.Rate.MaxRateKBps <= 0 || def.Rate.BurstBytes <= 0 {
		t.Fatalf("rate = %+v", def.Rate)
	}
}

func TestDefaultDoesNotAliasPaddingPointer(t *testing.T) {
	first := Default()
	first.Padding.SetEnabled(false)
	second := Default()
	if !second.Padding.On() {
		t.Fatal("Default() shares its padding pointer between calls")
	}
}

func TestMarshalRoundTrip(t *testing.T) {
	body, err := Marshal(Default())
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if !json.Valid(body) {
		t.Fatalf("marshaled profile is not JSON: %q", body)
	}
	parsed, err := ParseBytes(body)
	if err != nil {
		t.Fatalf("ParseBytes: %v", err)
	}
	def := Default()
	if parsed.Frame != def.Frame || parsed.Batch != def.Batch || parsed.Rate != def.Rate ||
		parsed.Decoy != def.Decoy || parsed.Pulse != def.Pulse || parsed.Lifecycle != def.Lifecycle {
		t.Fatalf("round trip changed the profile:\n got %+v\nwant %+v", parsed, def)
	}
	if !bytes.HasSuffix(body, []byte("\n")) {
		t.Fatal("marshaled profile must end with a newline")
	}
}

func TestNormalizeZeroValueUsesDefaults(t *testing.T) {
	got := Normalize(Config{})
	def := Default()
	if got.Version != SupportedVersion {
		t.Fatalf("version = %d", got.Version)
	}
	if got.Frame != def.Frame {
		t.Fatalf("frame = %+v, want %+v", got.Frame, def.Frame)
	}
	if got.Batch != def.Batch {
		t.Fatalf("batch = %+v, want %+v", got.Batch, def.Batch)
	}
	if got.Pulse != def.Pulse {
		t.Fatalf("pulse = %+v, want %+v", got.Pulse, def.Pulse)
	}
	if got.Lifecycle != def.Lifecycle {
		t.Fatalf("lifecycle = %+v, want %+v", got.Lifecycle, def.Lifecycle)
	}
	if got.Decoy != def.Decoy {
		t.Fatalf("decoy = %+v, want %+v", got.Decoy, def.Decoy)
	}

	if got.Rate.MaxRateKBps != 0 || got.Rate.BurstBytes != def.Rate.BurstBytes {
		t.Fatalf("rate = %+v, want max 0 and burst %d", got.Rate, def.Rate.BurstBytes)
	}
	if got.Padding.MinTotalBytes != def.Padding.MinTotalBytes ||
		got.Padding.MaxExtraBytes != def.Padding.MaxExtraBytes ||
		got.Padding.SmallExtraBytes != def.Padding.SmallExtraBytes {
		t.Fatalf("padding = %+v, want %+v", got.Padding, def.Padding)
	}
}

func TestLoadDirMissingUsesDefaults(t *testing.T) {
	cfg, found, err := LoadDir(t.TempDir())
	if err != nil {
		t.Fatalf("LoadDir: %v", err)
	}
	if found {
		t.Fatal("found = true for a directory without " + FileName)
	}
	if cfg.Batch.MaxBytes != Default().Batch.MaxBytes {
		t.Fatalf("missing file did not fall back to defaults: %+v", cfg.Batch)
	}
	if _, _, err := LoadDir(""); err != nil {
		t.Fatalf("empty dir: %v", err)
	}
}

func writeShape(t *testing.T, dir, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, FileName), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestLoadDirReadsProfile(t *testing.T) {
	dir := t.TempDir()
	writeShape(t, dir, `{
		"version": 1,
		"batch": {"window_ms": 2},
		"padding": {"min_total_bytes": 512},
		"pulse": {"ping_interval_ms": 1500},
		"rate": {"max_rate_kbps": 64}
	}`)
	cfg, found, err := LoadDir(dir)
	if err != nil {
		t.Fatalf("LoadDir: %v", err)
	}
	if !found {
		t.Fatal("profile was not found")
	}
	if cfg.Batch.WindowMs != 2 || cfg.Batch.MaxBytes != Default().Batch.MaxBytes {
		t.Fatalf("batch = %+v", cfg.Batch)
	}
	if cfg.Padding.MinTotalBytes != 512 || !cfg.Padding.On() {
		t.Fatalf("padding = %+v", cfg.Padding)
	}
	if cfg.Pulse.PingIntervalMs != 1500 || cfg.Pulse.ReadIdleMs != Default().Pulse.ReadIdleMs {
		t.Fatalf("pulse = %+v", cfg.Pulse)
	}
	if cfg.Rate.MaxRateKBps != 64 {
		t.Fatalf("rate = %+v", cfg.Rate)
	}
}

func TestLoadRejectsInvalidProfiles(t *testing.T) {
	dir := t.TempDir()
	writeShape(t, dir, `{"version": 99}`)
	if _, err := Load(Path(dir)); err == nil {
		t.Fatal("future version was accepted")
	}
	writeShape(t, dir, `{not json`)
	if _, err := Load(Path(dir)); err == nil {
		t.Fatal("broken JSON was accepted")
	}
	if _, err := Load(filepath.Join(dir, "absent.json")); err == nil {
		t.Fatal("missing file was accepted")
	}
}

func TestPadLenBounds(t *testing.T) {
	p := PadLen(Default().Padding, 10)
	if p < 54 || p > 373 {
		t.Fatalf("small payload pad %d outside the raw_ws reference range", p)
	}
	for i := 0; i < 500; i++ {
		pad := PadLen(Default().Padding, 4096)
		if pad < 0 || pad > 31 {
			t.Fatalf("large payload pad %d outside 0..31", pad)
		}
	}
	off := Default().Padding
	off.SetEnabled(false)
	if got := PadLen(off, 10); got != 0 {
		t.Fatalf("disabled padding returned %d", got)
	}
}

func TestPadPayloadKeepsValidJSON(t *testing.T) {
	payload := []byte(`{"type":"tick","ts":1}`)
	out := PadPayload(payload, Default().Padding)
	if len(out) < Default().Padding.MinTotalBytes || len(out) > Default().Padding.MinTotalBytes+Default().Padding.MaxExtraBytes {
		t.Fatalf("padded length %d outside the reference target range", len(out))
	}
	if !json.Valid(out) {
		t.Fatalf("padded payload is not valid JSON: %q", out)
	}
	for i := len(payload); i < len(out); i++ {
		if out[i] != ' ' {
			t.Fatalf("pad byte %d = %q, want space", i, out[i])
		}
	}
}

func TestNormalizeClampsRanges(t *testing.T) {
	got := Normalize(Config{
		Frame:     Frame{HeaderBytes: -5, MaxFrameBytes: -1, MaxMessageBytes: -1},
		Batch:     Batch{WindowMs: -1, MaxBytes: -3},
		Padding:   Padding{MinTotalBytes: -10, MaxExtraBytes: -20, SmallExtraBytes: -30},
		Pulse:     Pulse{PingIntervalMs: -1},
		Lifecycle: Lifecycle{WarmupMinMs: 500, WarmupMaxMs: 100, RotationMinMs: 900, RotationMaxMs: 100},
		Decoy:     Decoy{UplinkMinBytes: 900, UplinkMaxBytes: 100, BurstFrames: -2},
		Rate:      Rate{MaxRateKBps: -5, BurstBytes: -1},
	})
	if got.Frame.MaxMessageBytes < got.Frame.MaxFrameBytes {
		t.Fatalf("max_message_bytes %d < max_frame_bytes %d", got.Frame.MaxMessageBytes, got.Frame.MaxFrameBytes)
	}
	if got.Lifecycle.WarmupMaxMs < got.Lifecycle.WarmupMinMs {
		t.Fatalf("warmup range not clamped: %+v", got.Lifecycle)
	}
	if got.Lifecycle.RotationMaxMs < got.Lifecycle.RotationMinMs {
		t.Fatalf("rotation range not clamped: %+v", got.Lifecycle)
	}
	if got.Decoy.UplinkMaxBytes < got.Decoy.UplinkMinBytes {
		t.Fatalf("uplink range not clamped: %+v", got.Decoy)
	}
	if got.Rate.MaxRateKBps != 0 || got.Rate.BurstBytes <= 0 {
		t.Fatalf("rate not clamped: %+v", got.Rate)
	}
}
