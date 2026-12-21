package jellyfin

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/mimic"
)

type dropDownlinkTransport struct {
	base http.RoundTripper
	cut  atomic.Bool
}

func (d *dropDownlinkTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodGet && d.cut.Load() {
		return nil, errors.New("dropDownlinkTransport: connection reset by peer")
	}
	return d.base.RoundTrip(req)
}

func relayFront(t *testing.T, broker http.Handler) (*httptest.Server, *http.Client) {
	t.Helper()
	backend := httptest.NewServer(broker)
	t.Cleanup(backend.Close)

	target, err := url.Parse(backend.URL)
	if err != nil {
		t.Fatalf("parse backend: %v", err)
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.FlushInterval = -1
	return newHTTP2Front(t, proxy)
}

func TestBrokerKeepsTheTunnelAliveAcrossDownlinkOutages(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ProductName":"Jellyfin Server"}`)
	}))
	defer upstream.Close()

	broker, err := mimic.NewBroker(spec(), profileFor(""), mimic.BrokerConfig{
		Secret:      testSecret,
		UpstreamURL: upstream.URL,
		Logger:      testLogger{},
	})
	if err != nil {
		t.Fatalf("new broker: %v", err)
	}
	t.Cleanup(func() { _ = broker.Stop(context.Background()) })

	front, httpClient := relayFront(t, broker.Handler())

	registry := testRegistry(t, "alice")
	exitSrv := newExitServer(t, front.URL, registry, httpClient)

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	startExitServer(t, ctx, exitSrv, echoStreams)

	cut := &dropDownlinkTransport{base: httpClient.Transport}
	clientCfg := testConfig()
	clientCfg.URL = front.URL
	clientCfg.UserID = "alice"
	clientCfg.Role = "client"
	_, mux := startMux(t, clientCfg, testExitNodeID, &http.Client{Transport: cut}, testPipeSecret)

	waitForPair(t, broker, 2)

	roundTrip(t, ctx, mux, bytes.Repeat([]byte("prime"), 128))
	if got := broker.SessionCount(); got != 2 {
		t.Fatalf("broker holds %d sessions before the outage, want 2", got)
	}

	cut.cut.Store(true)
	stream, err := mux.OpenStream(ctx, map[string]any{"host": "media.example.com", "port": 443})
	if err != nil {
		t.Fatalf("open during the outage: %v", err)
	}
	_ = stream.SetDeadline(time.Now().Add(90 * time.Second))
	go func() {
		payload := bytes.Repeat([]byte("x"), 8<<10)
		for i := 0; i < 4000; i++ {
			if _, err := stream.Write(payload); err != nil {
				return
			}
		}
	}()

	time.Sleep(25 * time.Second)
	_ = stream.Close()
	cut.cut.Store(false)

	if got := broker.SessionCount(); got != 2 {
		t.Fatalf("broker holds %d sessions after the outage, want 2", got)
	}
	if got := broker.RoomCount(); got != 1 {
		t.Fatalf("broker holds %d rooms after the outage, want 1", got)
	}

	deadline := time.Now().Add(45 * time.Second)
	var lastWrite, lastRead error
	attempt := 0
	for time.Now().Before(deadline) {
		attempt++
		roundCtx, roundCancel := context.WithTimeout(ctx, 12*time.Second)
		payload := bytes.Repeat([]byte("after"), 64)
		s, err := mux.OpenStream(roundCtx, map[string]any{"host": "media.example.com", "port": 443})
		if err != nil {
			roundCancel()
			lastWrite, lastRead = err, nil
			time.Sleep(time.Second)
			continue
		}
		_ = s.SetDeadline(time.Now().Add(10 * time.Second))
		_, lastWrite = s.Write(payload)
		got := make([]byte, len(payload))
		_, lastRead = io.ReadFull(s, got)
		_ = s.Close()
		roundCancel()
		if lastWrite == nil && lastRead == nil && bytes.Equal(got, payload) {

			if got := broker.SessionCount(); got != 2 {
				t.Fatalf("broker holds %d sessions after recovery, want 2", got)
			}
			if got := broker.RoomCount(); got != 1 {
				t.Fatalf("broker holds %d rooms after recovery, want 1", got)
			}
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("the tunnel never recovered after the outage (%d attempts, write=%v read=%v, sessions=%d rooms=%d)",
		attempt, lastWrite, lastRead, broker.SessionCount(), broker.RoomCount())
}
