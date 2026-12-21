package relay

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	swsengine "github.com/Esteviredzu/shampoore/internal/transport/engine/sws"
)

func frameSizeBound(shape swsengine.Shape) (int, int) {
	padding := shape.Padding
	if !padding.On() {
		return 1, shape.Frame.MaxFrameBytes
	}
	lower := padding.MinTotalBytes
	upper := padding.MinTotalBytes + padding.MaxExtraBytes - 1
	if upper < lower {
		upper = lower
	}
	return lower, upper
}

func TestFeedEmitsParseableTicks(t *testing.T) {
	shape := swsengine.Default()
	feed := NewFeed(FeedOptions{})

	for i := 0; i < 50; i++ {
		frames := feed.Frames(shape)
		if len(frames) == 0 {
			t.Fatal("the feed produced no frames")
		}
		for _, frame := range frames {

			var msg struct {
				Type    string `json:"type"`
				TS      int64  `json:"ts"`
				Tickers map[string]struct {
					Price     float64 `json:"price"`
					Change24h float64 `json:"change24h"`
				} `json:"tickers"`
				News []struct {
					Time     string `json:"time"`
					Source   string `json:"source"`
					Title    string `json:"title"`
					Category string `json:"category"`
				} `json:"news"`
			}
			if err := json.Unmarshal(bytes.TrimRight(frame, " "), &msg); err != nil {
				t.Fatalf("frame is not parseable JSON: %v (%q)", err, frame)
			}
			if msg.Type != "tick" {
				t.Fatalf("type = %q, want tick", msg.Type)
			}
			if msg.TS <= 0 {
				t.Fatalf("ts = %d", msg.TS)
			}
			for symbol, quote := range msg.Tickers {
				if quote.Price <= 0 {
					t.Fatalf("%s price = %v", symbol, quote.Price)
				}
			}
			for _, item := range msg.News {
				if strings.TrimSpace(item.Title) == "" {
					t.Fatal("news item without a title")
				}
			}
		}
	}
}

func TestFeedUsesTheSiteSymbolSet(t *testing.T) {
	shape := swsengine.Default()

	seen := map[string]bool{}
	for i := 0; i < 20 && len(seen) < len(tickSymbols); i++ {
		for _, frame := range NewFeed(FeedOptions{}).Frames(shape) {
			var msg struct {
				Tickers map[string]json.RawMessage `json:"tickers"`
			}
			if err := json.Unmarshal(bytes.TrimRight(frame, " "), &msg); err != nil {
				t.Fatalf("parse: %v", err)
			}
			for symbol := range msg.Tickers {
				seen[symbol] = true
			}
		}
	}
	for _, symbol := range tickSymbols {
		if !seen[symbol] {
			t.Fatalf("the feed never reported %s", symbol)
		}
	}
}

func TestFeedHonoursBurstFrames(t *testing.T) {
	for _, burst := range []int{1, 2, 3, 5} {
		shape := swsengine.Normalize(swsengine.Shape{
			Decoy:   swsengine.Decoy{BurstFrames: burst},
			Padding: swsengine.Padding{MinTotalBytes: 64, MaxExtraBytes: 320, SmallExtraBytes: 32},
		})
		frames := NewFeed(FeedOptions{}).Frames(shape)
		if len(frames) != burst {
			t.Fatalf("burst %d produced %d frames", burst, len(frames))
		}
	}
}

func TestFeedFramesStayInsidePaddingBucket(t *testing.T) {
	shape := swsengine.Normalize(swsengine.Shape{
		Decoy:   swsengine.Decoy{BurstFrames: 2},
		Padding: swsengine.Padding{MinTotalBytes: 4096, MaxExtraBytes: 64, SmallExtraBytes: 8},
	})
	lower, upper := frameSizeBound(shape)
	for i := 0; i < 20; i++ {
		for _, frame := range NewFeed(FeedOptions{}).Frames(shape) {
			if len(frame) < lower || len(frame) > upper {
				t.Fatalf("frame %d bytes outside %d..%d", len(frame), lower, upper)
			}
		}
	}
}

func TestFeedPaddingCanBeDisabled(t *testing.T) {
	shape := swsengine.Normalize(swsengine.Shape{
		Decoy:   swsengine.Decoy{BurstFrames: 1},
		Padding: swsengine.Padding{Enabled: boolPtr(false)},
	})
	for i := 0; i < 20; i++ {
		for _, frame := range NewFeed(FeedOptions{}).Frames(shape) {
			if bytes.HasSuffix(frame, []byte(" ")) {
				t.Fatalf("unpadded frame ends with whitespace: %q", frame)
			}
			if !json.Valid(frame) {
				t.Fatalf("unpadded frame is not valid JSON: %q", frame)
			}
		}
	}
}

func TestFeedFramesVary(t *testing.T) {
	shape := swsengine.Normalize(swsengine.Shape{
		Decoy:   swsengine.Decoy{BurstFrames: 1},
		Padding: swsengine.Padding{Enabled: boolPtr(false)},
	})
	feed := NewFeed(FeedOptions{})
	first := feed.Frames(shape)
	second := feed.Frames(shape)
	if len(first) != 1 || len(second) != 1 {
		t.Fatalf("bursts = %d/%d", len(first), len(second))
	}
	if bytes.Equal(first[0], second[0]) {
		t.Fatal("two consecutive ticks are byte-identical; the feed looks frozen")
	}
}

func boolPtr(v bool) *bool { return &v }
