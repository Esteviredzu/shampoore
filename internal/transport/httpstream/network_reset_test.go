package httpstream

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/transport"
)

func TestNetworkChangeDoesNotResetDownlink(t *testing.T) {

	blocked := make(chan struct{})
	t.Cleanup(func() { close(blocked) })
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		case <-blocked:
		}
	}))
	defer srv.Close()

	profile := MimicProfile{DownlinkMode: DownlinkStream}.Normalize()
	c, err := NewClient(profile, ClientConfig{
		BaseURL:           srv.URL,
		Secret:            "secret",
		Namespace:         "ns",
		UserID:            "alice",
		Role:              RoleClient,
		ReadIdleTimeout:   30 * time.Second,
		ReconnectDelay:    10 * time.Millisecond,
		ReconnectMax:      20 * time.Millisecond,
		AllowInsecureHTTP: true,
	})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() { _ = c.Stop(context.Background()) }()

	time.Sleep(100 * time.Millisecond)
	c.NotifyNetworkChanged()

	receiveCtx, receiveCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer receiveCancel()
	for {
		_, err := c.Receive(receiveCtx)
		if errors.Is(err, context.DeadlineExceeded) {
			return
		}
		if errors.Is(err, transport.ErrTransportReset) {
			t.Fatalf("network change reset the session: %v", err)
		}
		if receiveCtx.Err() != nil {
			return
		}
	}
}
