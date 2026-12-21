package mimic

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/capability"
	"github.com/Esteviredzu/shampoore/internal/core/security"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/transport"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/httpstream"
)

const (
	probeKind     = "mimicprobe"
	probeSecret   = "mimic-probe-secret"
	probePipeKey  = "mimic-probe-pipe"
	probeExitID   = "77"
	probeDomain   = "probe.example.com"
	probeUpstream = "http://probe:8080"
)

type testLogger struct{}

func (testLogger) Trace(...any)                         {}
func (testLogger) Debug(...any)                         {}
func (testLogger) Info(...any)                          {}
func (testLogger) Warn(...any)                          {}
func (testLogger) Error(...any)                         {}
func (testLogger) Fatal(...any)                         {}
func (testLogger) Panic(...any)                         {}
func (testLogger) TraceContext(context.Context, ...any) {}
func (testLogger) DebugContext(context.Context, ...any) {}
func (testLogger) InfoContext(context.Context, ...any)  {}
func (testLogger) WarnContext(context.Context, ...any)  {}
func (testLogger) ErrorContext(context.Context, ...any) {}
func (testLogger) FatalContext(context.Context, ...any) {}
func (testLogger) PanicContext(context.Context, ...any) {}

func probeProfile() httpstream.MimicProfile {
	return httpstream.MimicProfile{
		Name:         probeKind,
		DownlinkMode: httpstream.DownlinkStream,
		DownlinkSpecs: []httpstream.RequestSpec{{
			Method: http.MethodGet,
			Paths:  []string{"/api/v1/tracks/{id}/stream"},
			Query: map[string][]string{
				"cursor": {"{cursor}"},
			},
			Headers: map[string]string{"Accept": "audio/mpeg"},
		}},
		UplinkSpecs: []httpstream.RequestSpec{{
			Method:       http.MethodPost,
			Paths:        []string{"/api/v1/scrobble"},
			ContentType:  "application/json",
			BodyTemplate: `{"payload":"{{PAYLOAD_B64}}"}`,
			PayloadField: "payload",
			Headers:      map[string]string{"Accept": "*/*"},
		}},
		SessionPlacement:    httpstream.SessionPlacement{Mode: httpstream.PlaceHeader, Name: "X-Probe-Session"},
		MaxStreamBytes:      32 << 20,
		MaxStreamDuration:   10 * time.Minute,
		DownlinkReplayBytes: 4 << 20,
		AckInterval:         200 * time.Millisecond,
		MaxUplinkInflight:   2,
		Padding:             httpstream.Padding{MinPad: 8, MaxPad: 64},
		UplinkBatchWindow:   10 * time.Millisecond,
		MaxUplinkBatchBytes: 16 << 10,
	}
}

func probeSpec() Spec {
	return Spec{
		Kind:          probeKind,
		DisplayName:   "Mimic Probe",
		Description:   "Synthetic profile used to prove the shared HTTP host",
		Engine:        "shttps",
		SecretKey:     probeKind + "_secret",
		SecretField:   "secret",
		SecretLabel:   "Probe Session Secret",
		DomainField:   "url",
		DefaultScheme: "https",
		Profile:       probeProfile(),
		Fallback: func(upstream string, logger logging.ContextLogger) http.Handler {
			return ProxyHandler(upstream, logger, nil)
		},
		DefaultUpstreamURL:   probeUpstream,
		DefaultBrokerListen:  ":8097",
		SidecarUpstream:      "http://%s:8080",
		RelayUpstream:        probeKind + "-broker:8097",
		RelayUpstreamPattern: "%s-broker:8097",
		RelayPortSpan:        2,
		RelaySignalPortIndex: 1,
		RelayCompose:         "  {{ .Name }}-broker:\n    image: debian:bookworm-slim\n    command: [-{{ .Prefix }}-listen, \"{{ .BrokerListen }}\", -{{ .Prefix }}-secret, \"{{ .Secret }}\", -{{ .Prefix }}-upstream, \"{{ .SidecarUpstream }}\"]\n",
		SupportsDecoy:        false,
	}
}

var registerProbeOnce sync.Once

func registerProbe(t *testing.T) {
	t.Helper()
	var err error
	registerProbeOnce.Do(func() {
		err = Register(probeSpec())
		if err == nil {
			RegisterRelaySidecars(probeSpec())
		}
	})
	if err != nil {
		t.Fatalf("register: %v", err)
	}
}

func TestRegisterAppliesEveryDescriptorContract(t *testing.T) {
	registerProbe(t)
	d, ok := app.DescriptorFor(probeKind)
	if !ok {
		t.Fatal("descriptor is not registered")
	}
	if d.Engine != "shttps" {
		t.Fatalf("engine = %q, want shttps (shared with every other HTTPS mirror)", d.Engine)
	}
	if d.Caps.Client == nil || d.Caps.Server == nil || d.Caps.Multiuser == nil ||
		d.Caps.Link == nil || d.Caps.Secrets == nil || d.Caps.Relay == nil {
		t.Fatalf("capabilities = %+v", d.Caps)
	}
	if d.DomainField != "url" || d.DefaultScheme != "https" {
		t.Fatalf("domain metadata = %q/%q", d.DomainField, d.DefaultScheme)
	}
	if d.Defaults["mux_flush_ms"] == nil || d.Defaults["mux_flush_threshold"] == nil {
		t.Fatalf("defaults = %+v", d.Defaults)
	}

	var secretField *app.Field
	var identityField, multiuserField *app.Field
	for i := range d.Fields {
		f := &d.Fields[i]
		switch f.Key {
		case "secret":
			secretField = f
		case "user_id":
			identityField = f
		case "multiuser":
			multiuserField = f
		}
	}
	if secretField == nil {
		t.Fatal("transport field \"secret\" is missing")
	}
	if !secretField.Required || secretField.Type != app.FieldTypePassword {
		t.Fatalf("secret field = %+v", *secretField)
	}
	if identityField == nil || identityField.Role != app.RoleIdentity || !identityField.Internal {
		t.Fatalf("identity field = %+v", identityField)
	}
	if multiuserField == nil || multiuserField.Role != app.RoleMultiuser || !multiuserField.Internal {
		t.Fatalf("multiuser field = %+v", multiuserField)
	}

	specs := d.Caps.Secrets.SecretSpecs()
	if len(specs) != 1 || specs[0].Key != probeKind+"_secret" {
		t.Fatalf("secret specs = %+v", specs)
	}
	if !contains(specs[0].Aliases, "secret") {
		t.Fatalf("secret aliases = %v, want the transport field", specs[0].Aliases)
	}

	relay := d.Caps.Relay
	if relay.RelayUpstream() != probeKind+"-broker:8097" {
		t.Fatalf("relay upstream = %q", relay.RelayUpstream())
	}
	if relay.RelayPortSpan() != 2 || relay.RelaySignalPortIndex() != 1 {
		t.Fatalf("relay ports = %d/%d", relay.RelayPortSpan(), relay.RelaySignalPortIndex())
	}
	sidecars := d.RelaySidecars()
	if len(sidecars) != 1 || sidecars[0].Name != probeKind+"-broker" {
		t.Fatalf("sidecars = %+v", sidecars)
	}
	for _, want := range []string{probeKind + "-listen", probeKind + "-secret", probeKind + "-upstream"} {
		if !contains(sidecars[0].Options, want) {
			t.Errorf("sidecar options %v are missing %q", sidecars[0].Options, want)
		}
	}

	asset, err := relay.RelayAsset(capability.RelayContext{
		ServiceName: "relay-route-5",
		Domain:      probeDomain,
		Ports:       []int{8098, 8097},
		Secrets:     map[string]string{probeKind + "_secret": "relay-secret"},
	})
	if err != nil {
		t.Fatalf("relay asset: %v", err)
	}

	if asset.Name != "relay-route-5-broker" || asset.Upstream != "127.0.0.1:8097" {
		t.Fatalf("asset identity = %+v", asset)
	}
	if asset.LocalUpstream != "127.0.0.1:8097" {
		t.Fatalf("local upstream = %q", asset.LocalUpstream)
	}
	for _, want := range []string{"relay-route-5-broker:", "-" + probeKind + "-listen", "relay-secret", "http://relay-route-5:8080"} {
		if !strings.Contains(string(asset.Compose), want) {
			t.Fatalf("compose is missing %q:\n%s", want, asset.Compose)
		}
	}
}

func TestLinkRoundTripUsesTransportField(t *testing.T) {
	registerProbe(t)
	d, _ := app.DescriptorFor(probeKind)

	client, err := d.BuildSubscriptionConfig(app.RouteParams{
		RouteID:    3,
		RouteName:  "probe",
		UserID:     "alice",
		ExitNodeID: probeExitID,
		Domain:     probeDomain,
		Secrets: map[string]string{
			probeKind + "_secret": probeSecret,
			"encryption_password": probePipeKey,
		},
	})
	if err != nil {
		t.Fatalf("subscription config: %v", err)
	}
	if client.Type != probeKind || client.UserID != "alice" || client.ExitNodeID != probeExitID {
		t.Fatalf("client settings = %+v", client)
	}

	link, err := app.EncodeURL(&client)
	if err != nil {
		t.Fatalf("encode link: %v", err)
	}
	if strings.Contains(link, "t64=") {
		t.Fatalf("link carries a t64 payload: %s", link)
	}
	parsed, err := app.ParseURL(link)
	if err != nil {
		t.Fatalf("parse link: %v", err)
	}
	var cfg Config
	if err := json.Unmarshal(parsed.Transport, &cfg); err != nil {
		t.Fatalf("decode transport: %v", err)
	}
	if cfg.URL != "https://"+probeDomain || cfg.Secret != probeSecret {
		t.Fatalf("parsed transport = %+v", cfg)
	}
	if cfg.Namespace != "route-3" {
		t.Fatalf("namespace = %q, want route-3", cfg.Namespace)
	}

	server, err := d.BuildServerConfig(app.RouteParams{
		RouteID:    3,
		RouteName:  "probe",
		ExitNodeID: probeExitID,
		Domain:     probeDomain,
		Secrets: map[string]string{
			probeKind + "_secret": probeSecret,
			"encryption_password": probePipeKey,
		},
	})
	if err != nil {
		t.Fatalf("server config: %v", err)
	}
	var serverCfg map[string]any
	if err := json.Unmarshal(server.Transport, &serverCfg); err != nil {
		t.Fatal(err)
	}
	if serverCfg["multiuser"] != true || serverCfg["mode"] != PairMode || serverCfg["role"] != "exit" {
		t.Fatalf("server transport = %+v", serverCfg)
	}
	if _, has := serverCfg["listen"]; has {
		t.Fatalf("pair exit must not listen: %+v", serverCfg)
	}
	if _, has := serverCfg["upstream_url"]; has {
		t.Fatalf("pair exit must not proxy: %+v", serverCfg)
	}
}

func TestConfigValidationAndQueryCodec(t *testing.T) {
	valid := Config{URL: "https://probe.example.com", Secret: "s"}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid config: %v", err)
	}
	if err := (Config{URL: "https://x", Secret: ""}).Validate(); err == nil {
		t.Fatal("empty secret must be rejected")
	}
	if err := (Config{URL: "http://x", Secret: "s"}).Validate(); err == nil {
		t.Fatal("insecure http must be rejected without the flag")
	}
	if err := (Config{URL: "http://x", Secret: "s", AllowInsecureHTTP: true}).Validate(); err != nil {
		t.Fatalf("http with flag: %v", err)
	}
	if err := (Config{URL: "https://x", Secret: "s", Mode: "weird"}).Validate(); err == nil {
		t.Fatal("unknown mode must be rejected")
	}
	if err := (Config{URL: "https://x", Secret: "s", Listen: "nonsense"}).Validate(); err == nil {
		t.Fatal("invalid listen address must be rejected")
	}

	q := url.Values{}
	EncodeQuery(Config{
		URL: "https://x", Secret: "s", Namespace: "route-1", UserID: "u",
		UpstreamURL: "http://up", Listen: ":9000", Multiuser: true,
	}, q)
	for _, key := range []string{"url", "secret", "ns", "user_id"} {
		if q.Get(key) == "" {
			t.Errorf("encoded query is missing %q", key)
		}
	}
	for _, key := range []string{"upstream_url", "listen"} {
		if q.Has(key) {
			t.Errorf("server-only %q leaked into the client query", key)
		}
	}
	decoded, err := DecodeQuery(q)
	if err != nil {
		t.Fatalf("decode query: %v", err)
	}
	if decoded.URL != "https://x" || decoded.Secret != "s" || decoded.Namespace != "route-1" {
		t.Fatalf("decoded = %+v", decoded)
	}
}

func TestTwoProfilesShareOneEngine(t *testing.T) {
	registerProbe(t)
	kind := probeKind
	profile := probeSpec().ProfileFor("")

	registry := auth.NewRegistry()
	if err := registry.Upsert(auth.UserSpec{UserID: "alice", Enabled: true}); err != nil {
		t.Fatal(err)
	}

	broker, err := NewBroker(probeSpec(), profile, BrokerConfig{
		Secret: probeSecret,
		Logger: testLogger{},
	})
	if err != nil {
		t.Fatalf("new broker: %v", err)
	}
	front, frontClient := newHTTP2Front(t, broker.Handler())

	exitCfg := Config{
		URL: front.URL, Secret: probeSecret, Namespace: "route-1",
		Role: "exit", Multiuser: true,
	}
	exit := NewMultiServer(probeSpec(), profile, exitCfg, testLogger{}, registry, probePipeKey, tunnel.Config{
		FlushThreshold: 12000,
		FlushInterval:  5 * time.Millisecond,
		Registry:       registry,
	})
	exit.SetExitNodeID(probeExitID)

	exit.SetHTTPClient(frontClient)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	exit.SetSessionHandler(echoStreams)
	if err := exit.Start(ctx); err != nil {
		t.Fatalf("exit start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = exit.Stop(stopCtx)
	})

	clientCfg := Config{URL: front.URL, Secret: probeSecret, Namespace: "route-1", Role: "client", UserID: "alice"}
	client, err := NewClient(kind, "shttps", profile, clientCfg, probeExitID, frontClient, testLogger{})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	secured, err := security.WrapClientTransport(client, probePipeKey, "alice", testLogger{})
	if err != nil {
		t.Fatalf("wrap client: %v", err)
	}
	mux := tunnel.New(secured, testLogger{}, tunnel.Config{
		FlushThreshold: 12000,
		FlushInterval:  5 * time.Millisecond,
		UserID:         "alice",
		ExitNodeID:     probeExitID,
	})
	if err := mux.Start(ctx); err != nil {
		t.Fatalf("mux start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = mux.Stop(stopCtx)
		_ = secured.Stop(stopCtx)
	})

	waitUntil(t, 15*time.Second, "pair sessions", func() bool { return broker.SessionCount() >= 2 })

	payload := bytes.Repeat([]byte("mimic-probe-"), 2048)
	stream, err := mux.OpenStream(ctx, map[string]any{"host": "probe.example.com", "port": 443})
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer stream.Close()
	_ = stream.SetDeadline(time.Now().Add(20 * time.Second))
	if _, err := stream.Write(payload); err != nil {
		t.Fatalf("write: %v", err)
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(stream, got); err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("echo mismatch: got %d bytes", len(got))
	}

	for name, layers := range map[string][]transport.Layer{
		"broker": broker.WalkLayers(),
		"exit":   exit.WalkLayers(),
	} {
		if len(layers) == 0 {
			t.Fatalf("%s reported no telemetry", name)
		}
		for _, layer := range layers {
			if layer.Type != kind {
				t.Fatalf("%s layer type = %q, want %q", name, layer.Type, kind)
			}
		}
	}
}

func TestStubFallbackServesFixedPaths(t *testing.T) {
	handler := StubHandler(map[string]StubResponse{
		"/ping": JSONStub(`{"ok":true}`),
	})
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ping", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ok":true`) {
		t.Fatalf("stub response = %d %q", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/nope", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown path status = %d, want the decoy 404", rec.Code)
	}
}

func newHTTP2Front(t *testing.T, handler http.Handler) (*httptest.Server, *http.Client) {
	t.Helper()
	srv := httptest.NewUnstartedServer(handler)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	client := srv.Client()
	if tr, ok := client.Transport.(*http.Transport); ok {
		tr.ForceAttemptHTTP2 = true
	} else {
		client = &http.Client{Transport: &http.Transport{ForceAttemptHTTP2: true, TLSClientConfig: client.Transport.(*http.Transport).TLSClientConfig}}
	}
	return srv, client
}

func echoStreams(ctx context.Context, mux multiplexing.StreamMultiplexer) error {
	for {
		stream, err := mux.AcceptStream(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		go func(s multiplexing.Stream) {
			defer s.Close()
			_, _ = io.Copy(s, s)
		}(stream)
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

func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
