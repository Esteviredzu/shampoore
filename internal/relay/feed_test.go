package relay

import (
	"bytes"
	"go/ast"
	"go/parser"
	"go/token"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/wsshape"
)

func frameSizeBounds(shape wsshape.Config) (int, int) {
	payloadMin := shape.Decoy.UplinkMinBytes
	if payloadMin <= 0 {
		payloadMin = 1
	}
	payloadMax := shape.Decoy.UplinkMaxBytes
	if payloadMax < payloadMin {
		payloadMax = payloadMin
	}
	padding := shape.Padding
	if !padding.On() {
		return payloadMin, payloadMax
	}
	lower := payloadMin
	if padding.MinTotalBytes > lower {
		lower = padding.MinTotalBytes
	}
	upper := payloadMax
	if padding.SmallExtraBytes > 0 {
		upper += padding.SmallExtraBytes - 1
	}
	if padding.MaxExtraBytes > 0 {
		target := padding.MinTotalBytes + padding.MaxExtraBytes - 1
		if target > upper {
			upper = target
		}
	}
	return lower, upper
}

func shapeWithBurst(burst, min, max int) wsshape.Config {
	return wsshape.Normalize(wsshape.Config{
		Decoy:   wsshape.Decoy{BurstFrames: burst, UplinkMinBytes: min, UplinkMaxBytes: max},
		Padding: wsshape.Padding{MinTotalBytes: 64, MaxExtraBytes: 320, SmallExtraBytes: 32},
	})
}

func TestFeedFramesFollowShape(t *testing.T) {
	shape := shapeWithBurst(3, 64, 1024)
	lower, upper := frameSizeBounds(shape)
	for i := 0; i < 50; i++ {
		frames := NewFeed(FeedOptions{}).Frames(shape)
		if len(frames) != shape.Decoy.BurstFrames {
			t.Fatalf("burst = %d, want %d", len(frames), shape.Decoy.BurstFrames)
		}
		for j, frame := range frames {
			if len(frame) < lower || len(frame) > upper {
				t.Fatalf("frame %d size %d outside %d..%d", j, len(frame), lower, upper)
			}
		}
	}
}

func TestFeedPaddingCanBeDisabled(t *testing.T) {
	shape := wsshape.Normalize(wsshape.Config{
		Decoy:   wsshape.Decoy{BurstFrames: 2, UplinkMinBytes: 40, UplinkMaxBytes: 80},
		Padding: wsshape.Padding{Enabled: boolPtr(false)},
	})
	for i := 0; i < 20; i++ {
		for _, frame := range NewFeed(FeedOptions{}).Frames(shape) {
			if len(frame) < 40 || len(frame) > 80 {
				t.Fatalf("unpadded frame size %d outside 40..80", len(frame))
			}
		}
	}
}

func TestFeedFramesAreOpaqueAndVary(t *testing.T) {
	shape := shapeWithBurst(2, 256, 256)
	feed := NewFeed(FeedOptions{})
	first := feed.Frames(shape)
	second := feed.Frames(shape)
	if len(first) != 2 || len(second) != 2 {
		t.Fatalf("bursts = %d/%d", len(first), len(second))
	}
	if bytes.Equal(first[0], first[1]) || bytes.Equal(first[0], second[0]) {
		t.Fatal("opaque frames repeat byte-for-byte")
	}
}

func boolPtr(v bool) *bool { return &v }

func TestFeedSourceHasNoContentText(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "feed.go", nil, 0)
	if err != nil {
		t.Fatalf("parse feed.go: %v", err)
	}
	imports := make(map[string]struct{}, len(file.Imports))
	for _, imp := range file.Imports {
		if imp.Path != nil {
			imports[imp.Path.Value] = struct{}{}
		}
	}
	ast.Inspect(file, func(node ast.Node) bool {
		lit, ok := node.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return true
		}
		if _, isImport := imports[lit.Value]; isImport {
			return true
		}
		t.Fatalf("feed.go contains a string literal %s; decoy content must stay in the website", lit.Value)
		return true
	})
}
