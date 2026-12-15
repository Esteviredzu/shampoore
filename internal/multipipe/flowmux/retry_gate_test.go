package flowmux

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/multipipe/stagger"
	"github.com/Esteviredzu/shampoore/internal/multipipe/status"
	"github.com/Esteviredzu/shampoore/internal/retry"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

func compressFlowmuxRetry(t *testing.T) {
	t.Helper()
	prevInterval := recoverInterval
	prevStep, prevMin, prevMax := retry.SlotStep, retry.SlotJitterMin, retry.SlotJitterMax
	prevBase, prevMaxBackoff := retry.BaseBackoff, retry.MaxBackoff
	prevHold := retry.HoldLimit
	prevStepStart, prevJMin, prevJMax := staggerStepForTest()
	recoverInterval = 5 * time.Millisecond
	retry.SlotStep = 3 * time.Millisecond
	retry.SlotJitterMin = 0
	retry.SlotJitterMax = time.Millisecond
	retry.BaseBackoff = 2 * time.Millisecond
	retry.MaxBackoff = 10 * time.Millisecond
	retry.HoldLimit = 5 * time.Second
	t.Cleanup(func() {
		recoverInterval = prevInterval
		retry.SlotStep, retry.SlotJitterMin, retry.SlotJitterMax = prevStep, prevMin, prevMax
		retry.BaseBackoff, retry.MaxBackoff = prevBase, prevMaxBackoff
		retry.HoldLimit = prevHold
		restoreStaggerForTest(prevStepStart, prevJMin, prevJMax)
	})
}

func staggerStepForTest() (time.Duration, time.Duration, time.Duration) {
	return stagger.Step, stagger.JitterMin, stagger.JitterMax
}

func restoreStaggerForTest(step, jmin, jmax time.Duration) {
	stagger.Step, stagger.JitterMin, stagger.JitterMax = step, jmin, jmax
}

type countingTransport struct {
	fakeTransport

	active *atomic.Int32
	peak   *atomic.Int32

	mu     sync.Mutex
	fail   bool
	starts int
}

func newCountingTransport(active, peak *atomic.Int32, fail bool) *countingTransport {
	return &countingTransport{active: active, peak: peak, fail: fail}
}

func (c *countingTransport) Start(ctx context.Context) error {
	cur := c.active.Add(1)
	for {
		observed := c.peak.Load()
		if cur <= observed || c.peak.CompareAndSwap(observed, cur) {
			break
		}
	}
	time.Sleep(4 * time.Millisecond)
	c.active.Add(-1)

	c.mu.Lock()
	c.starts++
	fail := c.fail
	c.mu.Unlock()
	if fail {
		return errRetryDown
	}
	return nil
}

func (c *countingTransport) setFail(fail bool) {
	c.mu.Lock()
	c.fail = fail
	c.mu.Unlock()
}

func (c *countingTransport) startCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.starts
}

var errRetryDown = errDown{}

type errDown struct{}

func (errDown) Error() string { return "flowmux: subflow down for the retry test" }

func TestFlowmuxRecoveryIsSerializedByTheRetryGate(t *testing.T) {
	compressFlowmuxRetry(t)
	stagger.Step = 0
	stagger.JitterMin = 0
	stagger.JitterMax = 0

	var active, peak atomic.Int32
	tubes := make([]*countingTransport, 3)
	transports := make([]transport.Transport, 3)
	names := []string{"0-raw_ws", "1-silo", "2-livekit"}
	for i := range tubes {
		tubes[i] = newCountingTransport(&active, &peak, true)
		transports[i] = tubes[i]
	}

	m := testFlowMux(t, transports, names)
	gate := retry.New()
	gate.Engage()
	m.SetRetryGate(gate)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := m.Start(ctx); err == nil {
		t.Fatal("start succeeded while every subflow was down")
	}

	for _, tube := range tubes {
		tube.setFail(false)
	}
	peak.Store(0)
	m.stateMu.Lock()
	m.ctx = ctx
	m.stateMu.Unlock()
	m.wg.Add(1)
	go m.recoverLoop()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		ready := 0
		for _, sf := range m.subflowList() {
			if sf.stateName() == status.StateReady {
				ready++
			}
		}
		if ready == len(names) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	ready := 0
	for _, sf := range m.subflowList() {
		if sf.stateName() == status.StateReady {
			ready++
		}
	}
	if ready != len(names) {
		t.Fatalf("%d/%d subflows recovered", ready, len(names))
	}
	if got := peak.Load(); got != 1 {
		t.Fatalf("peak concurrent recoveries = %d, want 1", got)
	}
}
