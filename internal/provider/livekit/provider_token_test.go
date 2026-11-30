package livekit

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
)

func tokenLifetime(t *testing.T, token string) int64 {
	t.Helper()
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("token is not a JWT: %q", token)
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode token payload: %v", err)
	}
	var claims struct {
		Expires int64 `json:"exp"`
		Issued  int64 `json:"iat"`
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Fatalf("parse token claims: %v", err)
	}
	return claims.Expires - claims.Issued
}

func TestProviderStaticTokenAndLegacyToken(t *testing.T) {
	static := &Provider{
		cfg: Config{
			SignalURL: "wss://livekit.example",
			Token:     "static-token",
			Room:      "static-room",
		},
		logger: nopLogger{},
	}
	token, url, room, err := static.connectionToken()
	if err != nil {
		t.Fatalf("static token: %v", err)
	}
	if token != "static-token" || url != "wss://livekit.example" || room != "static-room" {
		t.Fatalf("unexpected static token result: %q %q %q", token, url, room)
	}

	legacy := &Provider{
		cfg: Config{
			SignalURL: "wss://livekit.example",
			APIKey:    "key",
			APISecret: "secret",
			Room:      "legacy-room",
		},
		logger:   nopLogger{},
		identity: "alice",
	}
	token, _, room, err = legacy.connectionToken()
	if err != nil {
		t.Fatalf("legacy token: %v", err)
	}
	if token == "" || room != "legacy-room" {
		t.Fatalf("unexpected legacy token result: %q %q", token, room)
	}
	if lifetime := tokenLifetime(t, token); lifetime != int64(defaultClientTokenTTL.Seconds()) {
		t.Fatalf("default token lifetime = %ds, want %s", lifetime, defaultClientTokenTTL)
	}

	legacy.cfg.TokenTTLSeconds = 60
	token, _, _, err = legacy.connectionToken()
	if err != nil {
		t.Fatalf("configured token: %v", err)
	}
	if lifetime := tokenLifetime(t, token); lifetime != 60 {
		t.Fatalf("configured token lifetime = %ds, want 60s", lifetime)
	}
}
