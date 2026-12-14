package bond

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/transport"
)

type selfHealingTestTube struct {
	acceptingTube
	restarts atomic.Int32
}

func (t *selfHealingTestTube) SelfHealing() bool { return true }

func (t *selfHealingTestTube) RestartTransport(context.Context) error {
	t.restarts.Add(1)
	return nil
}

func (t *selfHealingTestTube) TransportGeneration() uint32 { return 0 }

func TestRequestTubeRestartSkipsSelfHealingTransports(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	self := &selfHealingTestTube{}
	bc := NewBondConn(ctx, []string{"0-raw_ws"}, []tubeLike{self}, testLogger{})
	defer func() { _ = bc.Close() }()

	sf := bc.sched.list()[0]
	bc.requestTubeRestart(sf)

	if sf.restartPending.Load() {
		t.Fatal("bond scheduled a restart for a self-healing transport")
	}
}

func TestTransportTubeForwardsSelfHealing(t *testing.T) {
	wrapped := &transportTube{t: fakeSelfHealingTransport{}}
	if !wrapped.SelfHealing() {
		t.Fatal("transportTube does not forward SelfHealing")
	}
	var plain fakeSelfHealingTransport
	if !plain.SelfHealing() {
		t.Fatal("test transport does not report itself as self-healing")
	}
}

type fakeSelfHealingTransport struct {
	transport.Transport
}

func (fakeSelfHealingTransport) SelfHealing() bool { return true }

func TestRequestTubeRestartStillRestartsPlainTransports(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	restartable := &restartablePlainTube{}
	bc := NewBondConn(ctx, []string{"0-plain"}, []tubeLike{restartable}, testLogger{})
	defer func() { _ = bc.Close() }()

	sf := bc.sched.list()[0]
	bc.requestTubeRestart(sf)
	if !sf.restartPending.Load() {
		t.Fatal("a restartable plain transport was not scheduled for a restart")
	}
}

type restartablePlainTube struct {
	acceptingTube
	restarts atomic.Int32
}

func (t *restartablePlainTube) RestartTransport(context.Context) error {
	t.restarts.Add(1)
	return nil
}

func (t *restartablePlainTube) TransportGeneration() uint32 { return 0 }

var _ = transport.ErrPipeReset
