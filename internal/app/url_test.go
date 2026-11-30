package app

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/url"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/logging"
)

const urlPayloadTestKind = "url_payload_test"

func init() {
	err := RegisterDescriptor(Descriptor{
		Kind: urlPayloadTestKind,
		Build: func(context.Context, *Settings, string, logging.ContextLogger, Values) (*BuildResult, error) {
			return &BuildResult{}, nil
		},
		DecodeURL: func(q url.Values) (json.RawMessage, error) {
			return json.Marshal(map[string]string{"hash": q.Get("hash")})
		},
		EncodeURL: func(raw json.RawMessage, q url.Values) error {
			var cfg struct {
				Hash string `json:"hash"`
			}
			if err := json.Unmarshal(raw, &cfg); err != nil {
				return err
			}
			q.Set("hash", cfg.Hash)
			return nil
		},
	})
	if err != nil {
		panic(err)
	}
}

func TestEncodeURLPreservesTransportFieldsUnknownToCodec(t *testing.T) {
	settings := &Settings{
		Type:               urlPayloadTestKind,
		Name:               "saas-route",
		UserID:             "route-7",
		ExitNodeID:         "2",
		EncryptionPassword: "pipe-secret",
		Transport:          json.RawMessage(`{"hash":"0123456789abcdef0123456789abcdef","board_url":"https://boards.example.com","cookies":"session=abc"}`),
	}
	link, err := EncodeURL(settings)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if !strings.Contains(link, transportPayloadParam+"=") {
		t.Fatalf("link does not carry the full transport payload: %s", link)
	}
	parsed, err := ParseURL(link)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	var tr map[string]string
	if err := json.Unmarshal(parsed.Transport, &tr); err != nil {
		t.Fatalf("decode parsed transport: %v", err)
	}
	want := map[string]string{
		"hash":    "0123456789abcdef0123456789abcdef",
		"cookies": "session=abc",
	}
	for key, value := range want {
		if tr[key] != value {
			t.Fatalf("transport[%q] = %q, want %q (all=%v)", key, tr[key], value, tr)
		}
	}
	if _, ok := tr["board_url"]; ok {
		t.Fatalf("server-only board_url leaked into the link: %v", tr)
	}
	if parsed.UserID != settings.UserID || parsed.ExitNodeID != settings.ExitNodeID ||
		parsed.EncryptionPassword != settings.EncryptionPassword {
		t.Fatalf("identity was not preserved: %+v", parsed)
	}
}

func TestParseURLLegacyLinkWithoutPayload(t *testing.T) {
	link := "shampoore://?type=" + urlPayloadTestKind + "&hash=abc"
	if _, err := ParseURL(link); err != nil {
		t.Fatalf("legacy link: %v", err)
	}
}

func TestEncodeURLStripsServerInternalsFromLink(t *testing.T) {
	settings := &Settings{
		Type:               urlPayloadTestKind,
		UserID:             "alice",
		ExitNodeID:         "2",
		EncryptionPassword: "alice-key",
		Transport: json.RawMessage(`{
			"hash":"0123456789abcdef0123456789abcdef",
			"exit_node_id":"9",
			"multiuser":true,
			"encryption_password":"inbound-key",
			"users":[{"user_id":"alice","encryption_password":"alice-key"},{"user_id":"bob","encryption_password":"bob-key"}]
		}`),
	}
	link, err := EncodeURL(settings)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if strings.Contains(link, "users") || strings.Contains(link, "bob-key") {
		t.Fatalf("link leaks server users: %s", link)
	}
	parsed, err := ParseURL(link)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	var tr map[string]any
	if err := json.Unmarshal(parsed.Transport, &tr); err != nil {
		t.Fatalf("decode transport: %v", err)
	}
	for _, key := range []string{"users", "multiuser", "exit_node_id", "encryption_password"} {
		if _, ok := tr[key]; ok {
			t.Fatalf("client transport still contains %q: %v", key, tr)
		}
	}
	if tr["hash"] != "0123456789abcdef0123456789abcdef" {
		t.Fatalf("board hash was lost: %v", tr)
	}

	if parsed.UserID != "alice" || parsed.ExitNodeID != "2" || parsed.EncryptionPassword != "alice-key" {
		t.Fatalf("top-level identity = %+v", parsed)
	}
}

func TestParseURLMergesLegacyFullPayload(t *testing.T) {
	legacy := map[string]any{
		"hash":                "0123456789abcdef0123456789abcdef",
		"board_url":           "https://boards.example.com/guest",
		"users":               []any{map[string]any{"user_id": "alice", "encryption_password": "alice-key"}},
		"multiuser":           true,
		"exit_node_id":        "9",
		"encryption_password": "inbound-key",
	}
	raw, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	q := url.Values{}
	q.Set("type", urlPayloadTestKind)
	q.Set("hash", "0123456789abcdef0123456789abcdef")
	q.Set("pw", "alice-key")
	q.Set("user_id", "alice")
	q.Set("exit_node_id", "2")
	q.Set(transportPayloadParam, base64.RawURLEncoding.EncodeToString(raw))
	parsed, err := ParseURL("shampoore://?" + q.Encode())
	if err != nil {
		t.Fatalf("parse legacy link: %v", err)
	}
	var tr map[string]any
	if err := json.Unmarshal(parsed.Transport, &tr); err != nil {
		t.Fatalf("decode transport: %v", err)
	}
	if tr["hash"] != "0123456789abcdef0123456789abcdef" {
		t.Fatalf("board hash was lost: %v", tr)
	}
	if _, ok := tr["board_url"]; ok {
		t.Fatalf("legacy server-only board_url leaked into client transport: %v", tr)
	}
	for _, key := range []string{"users", "multiuser", "exit_node_id", "encryption_password"} {
		if _, ok := tr[key]; ok {
			t.Fatalf("legacy internals leaked into client transport: %q", key)
		}
	}
}

func TestSanitizeClientTransportRecursesIntoMulti(t *testing.T) {
	raw := json.RawMessage(`{
		"strategy":"bond",
		"transports":[
			{"type":"raw_ws","transport":{"server_url":"wss://a","user_id":"alice","exit_node_id":"4","multiuser":true,"users":[{"user_id":"bob"}]}},
			{"type":"yandex","transport":{"hash":"0123456789abcdef0123456789abcdef","users":[]}}
		],
		"users":["top-level-must-go"]
	}`)
	clean := SanitizeClientTransport(raw)
	var cfg struct {
		Strategy   string `json:"strategy"`
		Transports []struct {
			Transport map[string]any `json:"transport"`
		} `json:"transports"`
		Users []any `json:"users"`
	}
	if err := json.Unmarshal(clean, &cfg); err != nil {
		t.Fatalf("decode sanitized transport: %v", err)
	}
	if len(cfg.Users) != 0 {
		t.Fatalf("top-level users survived: %v", cfg.Users)
	}
	if cfg.Strategy != "bond" || len(cfg.Transports) != 2 {
		t.Fatalf("multi structure changed: %s", clean)
	}
	for i, sub := range cfg.Transports {
		for _, key := range []string{"users", "multiuser", "exit_node_id"} {
			if _, ok := sub.Transport[key]; ok {
				t.Fatalf("subflow %d kept %q: %v", i, key, sub.Transport)
			}
		}
		if sub.Transport["user_id"] != "alice" && sub.Transport["hash"] == nil {
			t.Fatalf("subflow %d lost its identity parameter: %v", i, sub.Transport)
		}
	}
}

func TestNormalizeSchemeURL(t *testing.T) {
	cases := []struct {
		value, scheme, want string
	}{
		{"example.com", "wss", "wss://example.com"},
		{"://example.com", "https", "https://example.com"},
		{"example.com/path?x=1", "https", "https://example.com/path?x=1"},
		{"wss://example.com", "https", "wss://example.com"},
		{"  example.com  ", "", "example.com"},
		{"", "wss", ""},
	}
	for _, tc := range cases {
		if got := NormalizeSchemeURL(tc.value, tc.scheme); got != tc.want {
			t.Fatalf("NormalizeSchemeURL(%q, %q) = %q, want %q", tc.value, tc.scheme, got, tc.want)
		}
	}
}

func TestParseURLRejectsOversizedPayloadBeforeDecode(t *testing.T) {
	q := url.Values{}
	q.Set("type", urlPayloadTestKind)
	q.Set(transportPayloadParam, strings.Repeat("A", maxTransportPayloadBytes*4/3+9))
	if _, err := ParseURL(URLScheme + "://?" + q.Encode()); err == nil {
		t.Fatal("oversized transport payload was parsed")
	} else if !strings.Contains(err.Error(), "too large") {
		t.Fatalf("oversized payload error = %v", err)
	}
}
