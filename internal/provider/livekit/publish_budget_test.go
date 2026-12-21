package livekit

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"

	"github.com/Esteviredzu/shampoore/internal/transport"
)

func publishBudgetPipe(t *testing.T, remoteID string) *Pipe {
	t.Helper()
	p := newPipe(nil, "topic", "")
	p.SetRoomConnectedFunc(func() bool { return true })
	p.AttachLocal(&lksdk.LocalParticipant{})
	if remoteID != "" {
		p.SetRemoteID(remoteID)
	}

	p.peerPresent.Store(false)
	return p
}

func shrinkNoPeerBudget(t *testing.T, d time.Duration) {
	t.Helper()
	prev := noPeerPublishBudget
	noPeerPublishBudget = d
	t.Cleanup(func() { noPeerPublishBudget = prev })
}

func TestPublishBudgetUsesTheFullWindowForAKnownPeer(t *testing.T) {
	p := publishBudgetPipe(t, "server-1")
	if got := p.publishBudget(); got != publishRetryWindow {
		t.Fatalf("budget with a pinned peer = %s, want the full %s", got, publishRetryWindow)
	}
}

func TestPublishBudgetUsesTheShortWindowWithoutAPeer(t *testing.T) {
	p := publishBudgetPipe(t, "")
	if got := p.publishBudget(); got != noPeerPublishBudget {
		t.Fatalf("budget without a peer = %s, want %s", got, noPeerPublishBudget)
	}
}

func TestPublishBudgetIgnoresPeerPresent(t *testing.T) {
	p := publishBudgetPipe(t, "server-1")

	p.peerPresent.Store(false)
	absent := p.publishBudget()
	p.peerPresent.Store(true)
	present := p.publishBudget()

	if absent != publishRetryWindow || present != publishRetryWindow {
		t.Fatalf("peerPresent changed the budget: absent=%s present=%s, want %s both",
			absent, present, publishRetryWindow)
	}
}

func TestPreludeSurvivesAWarmingPublisherWithoutInboundTraffic(t *testing.T) {
	shrinkNoPeerBudget(t, 50*time.Millisecond)

	p := publishBudgetPipe(t, "server-1")
	var attempts atomic.Int64
	stubPublish(t, func([]byte, int) error {
		if attempts.Add(1) < 3 {
			return errors.New("could not ensure publisher connected: could not connect after timeout")
		}
		return nil
	})
	defer func() { _ = p.Stop(context.Background()) }()

	done := make(chan struct{})
	go func() {
		p.publishItem(context.Background(), outboundItem{data: []byte("SPV3-prelude")})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the prelude never finished")
	}

	if got := attempts.Load(); got != 3 {
		t.Fatalf("publish attempts = %d, want 3 (the short no-peer budget would have cut it at 1-2)", got)
	}
	select {
	case err := <-p.resetCh:
		t.Fatalf("a warming publisher reset the session: %v", err)
	default:
	}
}

func TestPublishWithoutAPeerResetsOnTheShortBudget(t *testing.T) {
	shrinkNoPeerBudget(t, 50*time.Millisecond)

	p := publishBudgetPipe(t, "")
	var attempts atomic.Int64
	stubPublish(t, func([]byte, int) error {
		attempts.Add(1)
		return errors.New("could not ensure publisher connected: could not connect after timeout")
	})
	defer func() { _ = p.Stop(context.Background()) }()

	p.publishItem(context.Background(), outboundItem{data: []byte("x")})

	select {
	case err := <-p.resetCh:
		if !errors.Is(err, transport.ErrTransportReset) {
			t.Fatalf("reset error = %v, want ErrTransportReset", err)
		}
	default:
		t.Fatal("a publish without a known peer never reset the session")
	}
	if got := attempts.Load(); got > 2 {
		t.Fatalf("publish attempts = %d, want the short budget to stop the loop early", got)
	}
}
