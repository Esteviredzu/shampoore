package bond

import (
	"context"
	"net"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/multipipe/status"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/socks5"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type meteredTube struct {
	*memEnd
	kind     string
	wireSent atomic.Int64
	wireRecv atomic.Int64
}

func newMeteredTube(kind string, end *memEnd) *meteredTube {
	return &meteredTube{memEnd: end, kind: kind}
}

func (m *meteredTube) Send(ctx context.Context, data []byte) error {
	err := m.memEnd.Send(ctx, data)
	if err == nil {
		m.wireSent.Add(int64(len(data)))
	}
	return err
}

func (m *meteredTube) Receive(ctx context.Context) ([]byte, error) {
	data, err := m.memEnd.Receive(ctx)
	if err == nil {
		m.wireRecv.Add(int64(len(data)))
	}
	return data, err
}

func (m *meteredTube) WalkLayers() []transport.Layer {
	return []transport.Layer{{
		Kind: "pipe", Type: m.kind, Name: "ws",
		Snapshot: transport.Snapshot{
			NetworkSent: m.wireSent.Load(),
			NetworkRecv: m.wireRecv.Load(),
			Timestamp:   time.Now(),
		},
	}}
}

func kindSet(kinds []string) map[string]bool {
	out := make(map[string]bool, len(kinds))
	for _, kind := range kinds {
		out[kind] = true
	}
	return out
}

func TestBondNamesFollowTransportIdentityRegardlessOfStartOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	kinds := []string{"raw_ws", "jellyfin", "livekit", "silo"}

	configured := []string{"silo", "jellyfin", "raw_ws", "livekit"}
	names := make([]string, len(configured))
	for i, kind := range configured {
		names[i] = status.Label(i, kind)
	}

	clientTubes := make([]transport.Transport, len(names))
	serverTubes := make([]transport.Transport, len(names))
	for i, kind := range configured {
		clientEnd, serverEnd := newMemPair()
		clientTubes[i] = newMeteredTube(kind, clientEnd)
		serverTubes[i] = newMeteredTube(kind, serverEnd)
	}

	srv := NewServer(names, nil, testLogger{}, tunnel.Config{
		FlushThreshold: 8192,
		FlushInterval:  5 * time.Millisecond,
	}, nil)
	srv.SetSessionHandler(func(hctx context.Context, mux multiplexing.StreamMultiplexer) error {
		return socks5.NewRemoteHandler(hctx, mux, testLogger{}, 32*1024, true).Run()
	})
	if err := srv.Start(ctx); err != nil {
		t.Fatalf("server start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = srv.Stop(stopCtx)
	})
	for i, name := range names {
		release, _ := srv.register(name, "alice", serverTubes[i])
		if release == nil {
			t.Fatalf("tube %s was not accepted by the aggregator", name)
		}
		t.Cleanup(release)
	}

	mux, err := NewMux(clientTubes, names, testLogger{})
	if err != nil {
		t.Fatalf("client mux: %v", err)
	}
	mux.SetIdentity("alice", "")
	if err := mux.Start(ctx); err != nil {
		t.Fatalf("client bond start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = mux.Stop(stopCtx)
	})

	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve socks address: %v", err)
	}
	socksAddr := probe.Addr().String()
	_ = probe.Close()
	local := socks5.NewLocalServer(socksAddr, mux, testLogger{}, true)
	go func() { _ = local.ListenAndServe(ctx) }()
	t.Cleanup(local.Stop)

	waitForSnapshots(t, mux, func(subs []status.Subflow) bool {
		if len(subs) != len(kinds) {
			return false
		}
		for _, sub := range subs {
			if sub.State != status.StateReady {
				return false
			}
		}
		return true
	})

	assertKinds := func(t *testing.T, where string, got []string) {
		t.Helper()
		if len(got) != len(kinds) {
			t.Fatalf("%s: %d subflows, want %d: %v", where, len(got), len(kinds), got)
		}
		want := kindSet(kinds)
		seen := make(map[string]bool, len(got))
		for _, name := range got {
			if name != status.Canonical(name) {
				t.Fatalf("%s: %q still carries an internal index prefix", where, name)
			}
			if !want[name] {
				t.Fatalf("%s: %q is not a configured transport kind", where, name)
			}
			if seen[name] {
				t.Fatalf("%s: duplicate subflow %q", where, name)
			}
			seen[name] = true
		}
	}
	statusNames := func(snap status.Snapshot) []string {
		out := make([]string, 0, len(snap.Subflows))
		for _, sub := range snap.Subflows {
			out = append(out, sub.Name)
		}
		sort.Strings(out)
		return out
	}

	assertKinds(t, "pool status before load", statusNames(mux.MultipipeStatus()))

	host, port := startBodySource(t)
	body := fetchThroughSOCKS(t, socksAddr, host, port, 512<<10)
	if len(body) != 512<<10 {
		t.Fatalf("received %d bytes, want %d", len(body), 512<<10)
	}

	agg := transport.NewStatsAggregatorWithTTL(time.Millisecond)
	var stats transport.AggregatedStats
	var firstAt time.Time
	for i := 0; i < 100; i++ {
		stats = agg.Update(mux.WalkLayers())
		if stats.Overall.UsefulSent+stats.Overall.UsefulRecv > 0 &&
			stats.Overall.NetworkSent+stats.Overall.NetworkRecv > 0 {
			if firstAt.IsZero() {
				firstAt = time.Now()
			} else if time.Since(firstAt) > 50*time.Millisecond {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if stats.Overall.UsefulSent+stats.Overall.UsefulRecv <= 0 {
		t.Fatalf("bond yields no useful bytes: %+v", stats.Overall)
	}
	if stats.Overall.NetworkSent+stats.Overall.NetworkRecv <= 0 {
		t.Fatalf("bond yields no wire bytes: %+v", stats.Overall)
	}
	if stats.Rates.Efficiency <= 0 || stats.Rates.Efficiency > 1.001 {
		t.Fatalf("bond efficiency = %v, want 0 < e <= 1", stats.Rates.Efficiency)
	}
	if stats.Rates.TxEfficiency <= 0 && stats.Rates.RxEfficiency <= 0 {
		t.Fatalf("bond direction efficiencies are both zero: %+v", stats.Rates)
	}

	var statNames []string
	for _, sub := range stats.Subflows {
		statNames = append(statNames, sub.Name)
		if sub.Name != status.Canonical(sub.Name) {
			t.Fatalf("stats subflow %q carries an internal index prefix", sub.Name)
		}
		if !kindSet(kinds)[sub.Name] {
			t.Fatalf("stats subflow %q is not a configured transport kind: %v", sub.Name, statNames)
		}
	}
	assertKinds(t, "traffic stats", statNames)

	wantWire := make(map[string]int64, len(kinds))
	for _, tr := range clientTubes {
		if tube, ok := tr.(*meteredTube); ok {
			wantWire[tube.kind] = tube.wireSent.Load() + tube.wireRecv.Load()
		}
	}
	pipeByKind := make(map[string]transport.Layer, len(kinds))
	for _, layer := range mux.WalkLayers() {
		if layer.Kind != "pipe" {
			continue
		}
		if !kindSet(kinds)[layer.Name] {
			t.Fatalf("pipe layer %q (type %q) is not a configured transport kind", layer.Name, layer.Type)
		}
		pipeByKind[layer.Name] = layer
	}
	if len(pipeByKind) != len(kinds) {
		t.Fatalf("pipe layers = %v, want one per transport kind", pipeByKind)
	}
	for kind, want := range wantWire {
		layer, ok := pipeByKind[kind]
		if !ok {
			continue
		}
		got := layer.Snapshot.NetworkSent + layer.Snapshot.NetworkRecv
		if got != want {
			t.Fatalf("layer %q carries %d wire bytes, but the %s tube carried %d: names are swapped",
				kind, got, kind, want)
		}
	}

	first := mux.MultipipeStatus()
	time.Sleep(120 * time.Millisecond)
	if len(body) > 0 {
		second := fetchThroughSOCKS(t, socksAddr, host, port, 256<<10)
		if len(second) != 256<<10 {
			t.Fatalf("second transfer received %d bytes", len(second))
		}
	}
	rates := mux.MultipipeStatus()
	var txTotal, rxTotal int64
	for _, sub := range rates.Subflows {
		txTotal += sub.TxBps
		rxTotal += sub.RxBps
	}
	if txTotal <= 0 && rxTotal <= 0 {
		t.Fatalf("bond reports no realtime rate under load: before=%+v after=%+v",
			first.Subflows, rates.Subflows)
	}

	assertKinds(t, "pool status under load", statusNames(rates))
}
