package livekit

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"

	"github.com/Esteviredzu/shampoore/internal/transport"
)

func fastWarmRetries(t *testing.T) {
	t.Helper()
	prevBackoff, prevWindow := publishRetryBackoff, warmRetryWindow
	publishRetryBackoff = time.Millisecond
	warmRetryWindow = 20 * time.Millisecond
	t.Cleanup(func() {
		publishRetryBackoff = prevBackoff
		warmRetryWindow = prevWindow
	})
}

func joinPipe(t *testing.T) *Pipe {
	t.Helper()
	p := newPipe(nil, "topic", "")
	p.SetRoomConnectedFunc(func() bool { return true })
	p.AttachLocal(&lksdk.LocalParticipant{})
	return p
}

func TestPrewarmQueuesAProbe(t *testing.T) {
	p := newPipe(nil, "topic", "")
	p.prewarm()
	if got := len(p.outbound); got != 0 {
		t.Fatalf("a warm-up was queued with no local participant: %d", got)
	}

	p.UpdateLocal(&lksdk.LocalParticipant{})
	if got := len(p.outbound); got != 0 {
		t.Fatalf("UpdateLocal queued %d items, want none", got)
	}

	p.SetRoomConnectedFunc(func() bool { return true })
	p.AttachLocal(&lksdk.LocalParticipant{})
	if got := len(p.outbound); got != 1 {
		t.Fatalf("queued items = %d, want exactly one warm-up probe", got)
	}
	select {
	case <-p.Ready():
	default:
		t.Fatal("the pipe did not report ready after the local participant was attached")
	}

	item := <-p.outbound
	if !item.warm {
		t.Fatal("the queued item is not a warm-up probe")
	}
	if len(item.data) != 0 {
		t.Fatalf("warm-up carried %d payload bytes", len(item.data))
	}
	if item.gen == 0 {
		t.Fatal("warm-up has no room generation")
	}
}

func TestPrewarmTracksTheRoomGeneration(t *testing.T) {
	p := joinPipe(t)
	first := <-p.outbound

	p.AttachLocal(&lksdk.LocalParticipant{})
	second := <-p.outbound

	if second.gen <= first.gen {
		t.Fatalf("generation did not advance: %d -> %d", first.gen, second.gen)
	}

	p.warmGen.Add(1)
	if p.Warm() {
		t.Fatal("Warm() reported true without any successful warm-up")
	}
}

func TestWarmPublisherPublishesAnLKHBFrameWithoutADestination(t *testing.T) {
	p := joinPipe(t)
	rec := stubPublish(t, func([]byte, int) error { return nil })
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	rec.waitFor(t, 1)
	payload := rec.payloads()[0]
	if !strings.HasPrefix(string(payload), "LKHB") {
		t.Fatalf("warm-up payload = %q, want an LKHB frame", payload)
	}

	if got := p.BytesSent(); got != 0 {
		t.Fatalf("warm-up counted as payload: bytesSent=%d", got)
	}
	if got := p.dataSent.Load(); got != 0 {
		t.Fatalf("warm-up counted as a data frame: %d", got)
	}
	if got := p.lastSentNs.Load(); got != 0 {
		t.Fatalf("warm-up moved lastSentNs to %d", got)
	}
}

func TestWarmUpMarksThePublisherWarm(t *testing.T) {
	p := joinPipe(t)
	results := make(chan error, 4)
	p.SetWarmHandler(func(err error) { results <- err })

	rec := stubPublish(t, func([]byte, int) error { return nil })
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	rec.waitFor(t, 1)
	select {
	case err := <-results:
		if err != nil {
			t.Fatalf("warm-up reported %v, want success", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no warm-up result was reported")
	}
	if !p.Warm() {
		t.Fatal("Warm() is false after a successful warm-up")
	}
}

func TestWarmUpRetriesTransientConnectFailures(t *testing.T) {
	p := joinPipe(t)
	var attempts atomic.Int64
	rec := stubPublish(t, func([]byte, int) error {
		if attempts.Add(1) < 3 {
			return errors.New("could not ensure publisher connected: could not connect after timeout")
		}
		return nil
	})
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	rec.waitFor(t, 3)
	deadline := time.Now().Add(2 * time.Second)
	for !p.Warm() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !p.Warm() {
		t.Fatal("a retried warm-up never succeeded")
	}
}

func TestWarmUpFailureDoesNotResetTheSession(t *testing.T) {
	p := joinPipe(t)
	results := make(chan error, 4)
	p.SetWarmHandler(func(err error) { results <- err })

	rec := stubPublish(t, func([]byte, int) error {
		return errors.New("could not ensure publisher connected: could not connect after timeout")
	})
	fastWarmRetries(t)

	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	rec.waitFor(t, 1)
	select {
	case err := <-results:
		if err == nil {
			t.Fatal("a failing warm-up reported success")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("a failing warm-up was never reported")
	}

	select {
	case err := <-p.resetCh:
		t.Fatalf("a failed warm-up reset the session: %v", err)
	default:
	}
	if p.Warm() {
		t.Fatal("a failed warm-up marked the publisher as warm")
	}
	if err := p.SendMessage(context.Background(), []byte("hello"), ""); err != nil {
		t.Fatalf("SendMessage after a failed warm-up: %v", err)
	}
}

func TestWarmUpStopsWhenTheRoomIsGone(t *testing.T) {
	p := newPipe(nil, "topic", "")
	p.SetRoomConnectedFunc(func() bool { return false })
	p.AttachLocal(&lksdk.LocalParticipant{})

	var attempts atomic.Int64
	rec := stubPublish(t, func([]byte, int) error {
		attempts.Add(1)
		return errors.New("could not ensure publisher connected: could not connect after timeout")
	})
	fastWarmRetries(t)

	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	rec.waitFor(t, 1)
	time.Sleep(100 * time.Millisecond)
	if got := attempts.Load(); got != 1 {
		t.Fatalf("warm-up attempts = %d, want 1 while the room is gone", got)
	}
}

func TestWarmUpAfterStopIsHarmless(t *testing.T) {
	p := joinPipe(t)
	rec := stubPublish(t, func([]byte, int) error { return nil })
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := p.Stop(context.Background()); err != nil {
		t.Fatalf("stop: %v", err)
	}

	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("restart: %v", err)
	}
	t.Cleanup(func() { _ = p.Stop(context.Background()) })
	p.AttachLocal(&lksdk.LocalParticipant{})

	rec.waitFor(t, 1)
	if !p.Warm() {

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && !p.Warm() {
			time.Sleep(5 * time.Millisecond)
		}
	}
	if !p.Warm() {
		t.Fatal("the restarted pipe never reported a warmed-up publisher")
	}
}

func TestWarmUpDoesNotUnlockKeepalives(t *testing.T) {
	p := joinPipe(t)
	stubPublish(t, func([]byte, int) error { return nil })
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	if p.heartbeatReady() {
		t.Fatal("a warm-up unlocked keepalives before the SecurePipe handshake")
	}
	if !p.roomIsConnected() {
		t.Fatal("room connectivity helper regressed")
	}
}

func TestPrewarmDoesNotBlockOnAFullQueue(t *testing.T) {
	p := newPipe(nil, "topic", "")
	p.SetRoomConnectedFunc(func() bool { return true })
	payload := make([]byte, maxPacketSize)
	for i := 0; i < outboundQueueSize; i++ {
		p.outbound <- outboundItem{data: payload}
	}

	start := time.Now()
	p.UpdateLocal(&lksdk.LocalParticipant{})
	if elapsed := time.Since(start); elapsed > 2*warmEnqueueTimeout {
		t.Fatalf("UpdateLocal blocked for %s on a full queue", elapsed)
	}
	select {
	case <-p.Ready():
	default:
		t.Fatal("the pipe did not become ready when the probe could not be queued")
	}
	if p.Warm() {
		t.Fatal("the publisher was reported warm without a probe")
	}
}

func TestWarmUpFailureSkipsThePublishErrorHandler(t *testing.T) {
	p := newPipe(nil, "topic", "")
	p.SetRoomConnectedFunc(func() bool { return true })
	var publishErrs atomic.Int64
	p.SetPublishErrorHandler(func(error) { publishErrs.Add(1) })

	done := make(chan error, 1)
	p.SetWarmHandler(func(err error) { done <- err })

	rec := stubPublish(t, func([]byte, int) error {
		return errors.New("livekit: message rejected")
	})
	fastWarmRetries(t)

	p.UpdateLocal(&lksdk.LocalParticipant{})
	p.prewarm()
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	rec.waitFor(t, 1)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("warm-up result was never reported")
	}
	if got := publishErrs.Load(); got != 0 {
		t.Fatalf("a failed warm-up reported %d publish errors", got)
	}
	select {
	case err := <-p.resetCh:
		t.Fatalf("a failed warm-up reset the session: %v", err)
	default:
	}
}

func TestWarmUpUsesTheSDKSeam(t *testing.T) {
	p := newPipe(nil, "topic", "")
	p.SetRoomConnectedFunc(func() bool { return true })

	var calls atomic.Int64
	rec := stubPublish(t, func([]byte, int) error {
		calls.Add(1)
		return nil
	})
	p.AttachLocal(&lksdk.LocalParticipant{})
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	rec.waitFor(t, 1)
	if got := calls.Load(); got < 1 {
		t.Fatalf("the warm-up never reached the SDK: %d calls", got)
	}
}

func TestWarmUpQueuedBeforeStartIsDrained(t *testing.T) {
	p := newPipe(nil, "topic", "")
	p.SetRoomConnectedFunc(func() bool { return true })
	results := make(chan error, 2)
	p.SetWarmHandler(func(err error) { results <- err })

	p.AttachLocal(&lksdk.LocalParticipant{})
	rec := stubPublish(t, func([]byte, int) error { return nil })

	if got := len(p.outbound); got != 1 {
		t.Fatalf("queued probes = %d, want 1 before Start", got)
	}
	if err := p.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = p.Stop(context.Background()) }()

	rec.waitFor(t, 1)
	select {
	case err := <-results:
		if err != nil {
			t.Fatalf("warm-up reported %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the queued warm-up was never drained")
	}

	_ = transport.ErrTransportReset
}
