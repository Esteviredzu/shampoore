package httpstream

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func mediaProfile() MimicProfile {
	authorization := `MediaBrowser Client="Jellyfin%20Web", Device="{browser}", DeviceId="{device}", Version="12.4.0"`
	return MimicProfile{
		DownlinkMode: httpstreamStream,
		DownlinkSpecs: []RequestSpec{{
			Method: http.MethodGet,
			Paths:  []string{"/Videos/{item}/stream.mp4"},
			Query: map[string][]string{
				"Static":        {"true"},
				"mediaSourceId": {"{item}"},
				"deviceId":      {"{device}"},
				"Tag":           {"{tag}"},
			},
			Headers: map[string]string{
				"Accept":        "video/mp4",
				"Range":         "bytes={offset}-{end}",
				"Authorization": authorization,
			},
		}},
		UplinkSpecs: []RequestSpec{{
			Method:       http.MethodPost,
			Paths:        []string{"/Sessions/Playing/Progress"},
			ContentType:  "application/json",
			BodyTemplate: `{"PlaySessionId":"{{PAYLOAD_B64}}"}`,
			PayloadField: "PlaySessionId",
			Headers: map[string]string{
				"Accept":        "*/*",
				"Authorization": authorization,
			},
		}},
		SessionPlacement: SessionPlacement{
			Mode:     PlaceMediaBrowser,
			Name:     "X-Emby-Token",
			Template: authorization,
		},
		CursorPlacement:   CursorNone,
		MaxStreamBytes:    64 << 10,
		MaxStreamDuration: 30 * time.Second,
		RangeChunks: []RangeChunk{
			{Min: 1 << 10, Max: 2 << 10, Weight: 1},
		},
		RangeTotalMin:       1 << 20,
		RangeTotalMax:       1 << 20,
		StreamContentType:   "video/mp4",
		StreamCacheControl:  "no-cache",
		UplinkResponse:      UplinkResponse{Status: http.StatusNoContent},
		UplinkPadMin:        16,
		UplinkPadMax:        64,
		Padding:             Padding{MinPad: 0, MaxPad: 8},
		UplinkBatchWindow:   time.Millisecond,
		MaxUplinkBatchBytes: 32 << 10,
	}
}

const httpstreamStream = DownlinkStream

type mediaRequest struct {
	Method   string
	Path     string
	RawQuery string
	Header   http.Header
}

type mediaRecorder struct {
	next http.Handler

	mu   sync.Mutex
	seen []mediaRequest
}

func (r *mediaRecorder) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	r.seen = append(r.seen, mediaRequest{
		Method:   req.Method,
		Path:     req.URL.Path,
		RawQuery: req.URL.RawQuery,
		Header:   req.Header.Clone(),
	})
	r.mu.Unlock()
	r.next.ServeHTTP(w, req)
}

func (r *mediaRecorder) snapshot() []mediaRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]mediaRequest, len(r.seen))
	copy(out, r.seen)
	return out
}

func newMediaHarness(t *testing.T) (*mediaRecorder, *Client, *httptest.Server, *http.Client) {
	t.Helper()
	profile := mediaProfile().Normalize()
	handler := NewHandler(profile, testServerConfig(nil), echoSession)
	if err := handler.Err(); err != nil {
		t.Fatalf("handler: %v", err)
	}
	recorder := &mediaRecorder{next: handler}
	srv, httpClient, _, _ := newH2Server(t, recorder)
	cfg := ClientConfig{
		BaseURL:          srv.URL,
		Secret:           testSecret,
		Namespace:        testNamespace,
		UserID:           "alice",
		ExitNodeID:       "42",
		HTTPClient:       httpClient,
		Logger:           testLogger{},
		MaxMessageSize:   32 << 10,
		AckInterval:      20 * time.Millisecond,
		ReadIdleTimeout:  5 * time.Second,
		ReconnectDelay:   10 * time.Millisecond,
		ReconnectMax:     50 * time.Millisecond,
		MaxUplinkRetries: 1,
	}
	client, err := NewClient(profile, cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return recorder, client, srv, httpClient
}

func TestDownlinkURLCarriesNoCursor(t *testing.T) {
	recorder, client, _, _ := newMediaHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	startClient(t, client, ctx)

	payload := make([]byte, 2<<10)
	go func() {
		for i := 0; i < 16; i++ {
			if err := client.Send(ctx, payload); err != nil {
				return
			}
		}
	}()
	go func() {
		for {
			if _, err := client.Receive(ctx); err != nil {
				return
			}
		}
	}()
	waitUntil(t, 5*time.Second, "downlink request", func() bool {
		for _, req := range recorder.snapshot() {
			if req.Method == http.MethodGet {
				return true
			}
		}
		return false
	})

	for _, req := range recorder.snapshot() {
		if strings.Contains(req.RawQuery, cursorQueryParam+"=") {
			t.Fatalf("downlink query %q carries the transport cursor", req.RawQuery)
		}
		if strings.Contains(req.URL(), "cursor") {
			t.Fatalf("downlink url %q carries the transport cursor", req.URL())
		}
	}
}

func (r mediaRequest) URL() string { return r.Path + "?" + r.RawQuery }

func TestDownlinkIdentifiersStayStableAcrossRequests(t *testing.T) {
	recorder, client, _, _ := newMediaHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	startClient(t, client, ctx)

	payload := make([]byte, 2<<10)
	go func() {
		for i := 0; i < 16; i++ {
			if err := client.Send(ctx, payload); err != nil {
				return
			}
		}
	}()
	go func() {
		for {
			if _, err := client.Receive(ctx); err != nil {
				return
			}
		}
	}()
	waitUntil(t, 8*time.Second, "two downlink requests", func() bool {
		count := 0
		for _, req := range recorder.snapshot() {
			if req.Method == http.MethodGet {
				count++
			}
		}
		return count >= 2
	})

	items := map[string]struct{}{}
	devices := map[string]struct{}{}
	tags := map[string]struct{}{}
	for _, req := range recorder.snapshot() {
		if req.Method != http.MethodGet {
			continue
		}
		values, err := parseQuery(req.RawQuery)
		if err != nil {
			t.Fatalf("parse query %q: %v", req.RawQuery, err)
		}
		items[values["mediaSourceId"]] = struct{}{}
		devices[values["deviceId"]] = struct{}{}
		tags[values["Tag"]] = struct{}{}
		if values["Static"] != "true" {
			t.Fatalf("Static = %q", values["Static"])
		}
		if !strings.HasPrefix(req.Path, "/Videos/") {
			t.Fatalf("path = %q", req.Path)
		}
		wantItem := strings.TrimSuffix(strings.TrimPrefix(req.Path, "/Videos/"), "/stream.mp4")
		if wantItem != values["mediaSourceId"] {
			t.Fatalf("mediaSourceId %q does not match the path %q", values["mediaSourceId"], req.Path)
		}
		if !strings.Contains(req.Header.Get("Authorization"), `DeviceId="`+values["deviceId"]+`"`) {
			t.Fatalf("deviceId %q disagrees with Authorization %q", values["deviceId"], req.Header.Get("Authorization"))
		}
		if len(values["Tag"]) != 32 {
			t.Fatalf("Tag %q is not a 32-hex validator", values["Tag"])
		}
	}
	if len(items) != 1 || len(devices) != 1 || len(tags) != 1 {
		t.Fatalf("identifiers rolled between requests: items=%d devices=%d tags=%d", len(items), len(devices), len(tags))
	}
}

func TestDownlinkRangeIsBounded(t *testing.T) {
	recorder, client, _, _ := newMediaHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	startClient(t, client, ctx)

	payload := make([]byte, 2<<10)
	go func() {
		for i := 0; i < 16; i++ {
			if err := client.Send(ctx, payload); err != nil {
				return
			}
		}
	}()
	go func() {
		for {
			if _, err := client.Receive(ctx); err != nil {
				return
			}
		}
	}()
	waitUntil(t, 8*time.Second, "two downlink requests", func() bool {
		count := 0
		for _, req := range recorder.snapshot() {
			if req.Method == http.MethodGet {
				count++
			}
		}
		return count >= 2
	})

	var offsets []int64
	for _, req := range recorder.snapshot() {
		if req.Method != http.MethodGet {
			continue
		}
		header := req.Header.Get("Range")
		if !strings.HasPrefix(header, "bytes=") {
			t.Fatalf("range header = %q", header)
		}
		spec := strings.TrimPrefix(header, "bytes=")
		parts := strings.SplitN(spec, "-", 2)
		start, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			t.Fatalf("range start %q: %v", parts[0], err)
		}
		end, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil {
			t.Fatalf("range end %q: %v", parts[1], err)
		}
		if end < start {
			t.Fatalf("range %q is inverted", header)
		}
		if span := end - start + 1; span > 2<<10 {
			t.Fatalf("range %q spans %d bytes, larger than the planned chunk", header, span)
		}
		offsets = append(offsets, start)
	}
	if len(offsets) < 2 {
		t.Fatalf("only %d range requests observed", len(offsets))
	}
	for i := 1; i < len(offsets); i++ {
		if offsets[i] <= offsets[i-1] {
			t.Fatalf("range offsets do not advance: %v", offsets)
		}
	}
}

func TestUplinkAcknowledgedWithNoContent(t *testing.T) {
	_, client, _, _ := newMediaHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	startClient(t, client, ctx)

	if err := client.Send(ctx, []byte("progress-1")); err != nil {
		t.Fatalf("send against a 204 acknowledgement: %v", err)
	}
}

func TestMediaBrowserTokenPlacement(t *testing.T) {
	profile := mediaProfile().Normalize()
	req := httptest.NewRequest(http.MethodGet, "https://media.example.com/Videos/x/stream.mp4", nil)
	token := "abc.def.ghi"
	if err := profile.applySessionToken(req, token); err != nil {
		t.Fatalf("apply token: %v", err)
	}
	authorization := req.Header.Get("Authorization")
	if !strings.Contains(authorization, `Token="`+token+`"`) {
		t.Fatalf("authorization = %q", authorization)
	}
	if !strings.Contains(authorization, `Client="Jellyfin%20Web"`) {
		t.Fatalf("token placement dropped the client block: %q", authorization)
	}
	if strings.Count(authorization, "Token=") != 1 {
		t.Fatalf("token appears more than once: %q", authorization)
	}

	if err := profile.applySessionToken(req, token); err != nil {
		t.Fatalf("reapply token: %v", err)
	}
	if strings.Count(req.Header.Get("Authorization"), "Token=") != 1 {
		t.Fatalf("reapply duplicated the token: %q", req.Header.Get("Authorization"))
	}

	extracted := profile.extractSessionToken(req)
	if extracted != token {
		t.Fatalf("extracted %q, want %q", extracted, token)
	}

	legacy := httptest.NewRequest(http.MethodGet, "https://media.example.com/Videos/x/stream.mp4", nil)
	legacy.Header.Set("X-Emby-Token", token)
	if got := profile.extractSessionToken(legacy); got != token {
		t.Fatalf("legacy header extracted %q, want %q", got, token)
	}
}

func TestUplinkBodyStaysCompact(t *testing.T) {
	profile := mediaProfile()
	profile.UplinkPadMin = 96
	profile.UplinkPadMax = 900
	profile = profile.Normalize()
	payload := make([]byte, 200)
	frame := encodeFrame(frameData, [16]byte{}, 1, 1, 0, [][]byte{payload}, 0)
	_, body, err := profile.UplinkSpecs[0].WrapUplinkBody(frame)
	if err != nil {
		t.Fatalf("wrap body: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("body is not json: %v", err)
	}
	playSession, ok := decoded["PlaySessionId"].(string)
	if !ok {
		t.Fatalf("PlaySessionId = %#v", decoded["PlaySessionId"])
	}
	if _, err := base64.StdEncoding.DecodeString(playSession); err != nil {
		t.Fatalf("PlaySessionId is not base64: %v", err)
	}
	if len(body) > 4096 {
		t.Fatalf("compact uplink body grew to %d bytes", len(body))
	}
}

func TestCursorHeaderPlacement(t *testing.T) {
	profile := mediaProfile()
	profile.CursorPlacement = CursorHeader
	profile = profile.Normalize()
	var seen atomic.Value
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			seen.Store(r.Header.Get(cursorHeaderName))
			w.Header().Set("Content-Type", "application/octet-stream")
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer srv.Close()
	cfg := ClientConfig{
		BaseURL:         srv.URL,
		Secret:          testSecret,
		Namespace:       testNamespace,
		UserID:          "alice",
		HTTPClient:      srv.Client(),
		Logger:          testLogger{},
		MaxMessageSize:  8 << 10,
		AckInterval:     20 * time.Millisecond,
		ReadIdleTimeout: time.Second,
		ReconnectDelay:  10 * time.Millisecond,
		ReconnectMax:    50 * time.Millisecond,
	}
	client, err := NewClient(profile, cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	startClient(t, client, ctx)
	waitUntil(t, 3*time.Second, "cursor header", func() bool {
		value, _ := seen.Load().(string)
		return value != ""
	})
	if value, _ := seen.Load().(string); value != "0" {
		t.Fatalf("cursor header = %q", value)
	}
}

func TestRangeTotalIsDeterministicPerSession(t *testing.T) {
	profile := mediaProfile().Normalize()
	total := profile.RangeTotalFor("abc")
	if total != profile.RangeTotalFor("abc") {
		t.Fatal("range total is not deterministic")
	}
	if total < int64(profile.RangeTotalMin) || total > int64(profile.RangeTotalMax) {
		t.Fatalf("range total %d out of bounds", total)
	}
}

func waitUntil(t *testing.T, timeout time.Duration, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if fn() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func parseQuery(raw string) (map[string]string, error) {
	out := map[string]string{}
	for _, pair := range strings.Split(raw, "&") {
		if pair == "" {
			continue
		}
		key, value, found := strings.Cut(pair, "=")
		if !found {
			out[key] = ""
			continue
		}
		decodedKey, err := url.QueryUnescape(key)
		if err != nil {
			return nil, err
		}
		decodedValue, err := url.QueryUnescape(value)
		if err != nil {
			return nil, err
		}
		out[decodedKey] = decodedValue
	}
	return out, nil
}
