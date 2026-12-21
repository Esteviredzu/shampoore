package sws

import (
	"context"
	"encoding/json"
	"net/url"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	swsengine "github.com/Esteviredzu/shampoore/internal/transport/engine/sws"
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

func testConfig(serverURL string, batch bool) Config {
	return Config{
		ServerURL: serverURL,
		Room:      "room-1",
		Password:  "secret",
		Batch:     batch,
		Padding:   true,
		Shape:     swsengine.DefaultShape(),
	}
}

func TestBuildAppliesAdvancedShapeValues(t *testing.T) {
	s := &app.Settings{
		Type:      "sws",
		Transport: json.RawMessage(`{"server_url":"wss://127.0.0.1:1","room":"r","password":"p"}`),
		Advanced: app.Values{
			"shape_max_rate_kbps":       "64",
			"shape_batch_window_ms":     "2",
			"shape_ping_interval_ms":    "1500",
			"shape_pad_min_total_bytes": "128",
		},
	}
	res, err := build(context.Background(), s, "client", testLogger{}, app.Values{})
	if err != nil {
		t.Fatalf("build: %v", err)
	}

	raw, err := json.Marshal(s.Transport)
	if err != nil {
		t.Fatalf("marshal transport: %v", err)
	}
	var cfg Config
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatalf("unmarshal transport: %v", err)
	}
	swsengine.ApplyShapeOverrides(&cfg, s.Advanced)
	if cfg.Shape.Rate.MaxRateKBps != 64 {
		t.Fatalf("rate override not applied: %+v", cfg.Shape.Rate)
	}
	if cfg.Shape.Batch.WindowMs != 2 {
		t.Fatalf("batch window = %d", cfg.Shape.Batch.WindowMs)
	}
	if cfg.Shape.Pulse.PingIntervalMs != 1500 {
		t.Fatalf("ping interval = %d", cfg.Shape.Pulse.PingIntervalMs)
	}
	if cfg.Shape.Padding.MinTotalBytes != 128 || !cfg.Shape.Padding.On() {
		t.Fatalf("padding = %+v", cfg.Shape.Padding)
	}
	if res.Transport == nil {
		t.Fatal("build returned no transport")
	}
}

func TestShapeURLCodecRoundTrip(t *testing.T) {
	q := url.Values{}
	q.Set("server_url", "wss://example.test")
	q.Set("room", "room-1")
	q.Set("password", "secret")
	q.Set("batch", "1")
	q.Set("padding", "1")
	q.Set("shape_batch_window_ms", "3")
	q.Set("shape_pad_min_total_bytes", "96")
	q.Set("shape_max_rate_kbps", "128")

	raw, err := decodeURL(q)
	if err != nil {
		t.Fatalf("decodeURL: %v", err)
	}
	var cfg Config
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if cfg.Shape.Batch.WindowMs != 3 || cfg.Shape.Padding.MinTotalBytes != 96 || !cfg.Shape.Padding.On() {
		t.Fatalf("decoded shape = %+v", cfg.Shape)
	}
	if cfg.Shape.Rate.MaxRateKBps != 128 {
		t.Fatalf("decoded rate = %+v", cfg.Shape.Rate)
	}

	out := url.Values{}
	if err := encodeURL(raw, out); err != nil {
		t.Fatalf("encodeURL: %v", err)
	}
	for key, want := range map[string]string{
		"shape_batch_window_ms":     "3",
		"shape_pad_min_total_bytes": "96",
		"shape_max_rate_kbps":       "128",
	} {
		if got := out.Get(key); got != want {
			t.Fatalf("%s = %q, want %q", key, got, want)
		}
	}
}
