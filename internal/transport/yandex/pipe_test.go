package yandex

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/testutil/yandexboard"
)

func TestOutboundSnapshotAckPreservesConcurrentUpdate(t *testing.T) {
	p := &YandexPipe{
		cfg:           PipeConfig{SendBatch: 2},
		outboundBuf:   map[string]string{"a": "1", "b": "2", "c": "3"},
		outboundOrder: []string{"a", "b", "c"},
	}

	batch := p.snapshotOutbound()
	if batch.orderLen != 2 || len(batch.ids) != 2 {
		t.Fatalf("unexpected snapshot: %+v", batch)
	}
	if batch.ids[0] != "a" || batch.values[0] != "1" ||
		batch.ids[1] != "b" || batch.values[1] != "2" {
		t.Fatalf("unexpected snapshot contents: %+v", batch)
	}

	p.outboundBuf["a"] = "updated"
	p.ackOutbound(batch)

	if _, ok := p.outboundBuf["b"]; ok {
		t.Fatal("delivered value b was not removed")
	}
	if got := p.outboundBuf["a"]; got != "updated" {
		t.Fatalf("updated value was lost: %q", got)
	}
	if _, ok := p.outboundBuf["c"]; !ok {
		t.Fatal("queued value c was lost")
	}
	if len(p.outboundOrder) != 2 || p.outboundOrder[0] != "c" || p.outboundOrder[1] != "a" {
		t.Fatalf("outbound order = %v, want [c a]", p.outboundOrder)
	}
}

func TestOutboundSnapshotSkipsMissingEntries(t *testing.T) {
	p := &YandexPipe{
		cfg:           PipeConfig{SendBatch: 3},
		outboundBuf:   map[string]string{"a": "1", "c": "3"},
		outboundOrder: []string{"a", "missing", "c"},
	}

	batch := p.snapshotOutbound()
	if batch.orderLen != 3 || len(batch.ids) != 2 {
		t.Fatalf("unexpected snapshot: %+v", batch)
	}
	p.ackOutbound(batch)

	if len(p.outboundBuf) != 0 {
		t.Fatalf("outbound buffer is not empty: %v", p.outboundBuf)
	}
	if len(p.outboundOrder) != 0 {
		t.Fatalf("outbound order is not empty: %v", p.outboundOrder)
	}
}

func TestCreateBoardObjectKeepsBoardSchemaStandard(t *testing.T) {
	obj := createBoardObject("id-1", "dmFsdWU=", "participant", "dashboard")
	attrs, ok := obj["_attributes_"].(map[string]any)
	if !ok {
		t.Fatalf("_attributes_ = %#v", obj["_attributes_"])
	}
	allowed := map[string]bool{
		"id": true, "parent": true, "type": true, "value": true,
		"style": true, "vertex": true, "path": true, "stroke": true,
		"strokeWidth": true, "index": true, "base_width": true,
		"base_height": true, "creatorHash": true,
	}
	if len(attrs) != len(allowed) {
		t.Fatalf("_attributes_ has %d keys, want %d: %v", len(attrs), len(allowed), attrs)
	}
	for key := range allowed {
		if _, ok := attrs[key]; !ok {
			t.Fatalf("missing board attribute %q in %v", key, attrs)
		}
	}
	for key := range attrs {
		if strings.HasPrefix(key, "shampoore") {
			t.Fatalf("project marker leaked into board JSON: %q", key)
		}
	}
	if attrs["value"] != "dmFsdWU=" {
		t.Fatalf("value = %v", attrs["value"])
	}
	if obj["hash"] != "id-1" {
		t.Fatalf("hash = %v", obj["hash"])
	}
}

func TestMockBoardRejectsUnknownAttributes(t *testing.T) {
	board := yandexboard.New(t)
	board.Install(SetEndpointsForTest)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pipe := newTestPipe(t, ctx, logging.New("yandex-strict-board", false))
	obj := createBoardObject("bad-id", "dmFsdWU=", "participant", "dashboard")
	obj["_attributes_"].(map[string]any)["shampoore_ns"] = "route-9"

	if _, err := pipe.client.SendObjects(ctx,
		[]map[string]any{obj}, map[string]bool{"bad-id": false}, true); err == nil {
		t.Fatal("mock board accepted a non-standard _attributes_ key")
	}
	if board.RejectedObjects() == 0 {
		t.Fatal("mock board did not record the rejected packet")
	}
}
