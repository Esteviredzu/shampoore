package livekit

import (
	"context"
	"errors"
	"testing"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
)

func TestPipeWaitsForRoomReadiness(t *testing.T) {
	p := newPipe(nil, "shampoore", "")
	select {
	case <-p.Ready():
		t.Fatal("pipe reported ready before the room was joined")
	default:
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := p.SendMessage(ctx, []byte("x"), ""); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SendMessage before ready = %v, want deadline exceeded", err)
	}

	p.UpdateLocal(nil)
	select {
	case <-p.Ready():
		t.Fatal("pipe became ready with a nil local participant")
	default:
	}

	p.UpdateLocal(&lksdk.LocalParticipant{})
	select {
	case <-p.Ready():
	case <-time.After(time.Second):
		t.Fatal("pipe did not become ready after the local participant was set")
	}
}
