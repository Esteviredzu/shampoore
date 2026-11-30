package app

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/logging"
)

func TestBuildRuntimeRejectsClientIdentityWithoutKey(t *testing.T) {
	_, err := BuildRuntime(context.Background(), &Settings{
		Type:               urlPayloadTestKind,
		UserID:             "alice",
		EncryptionPassword: "",
	}, "client", logging.New("app-test", false))
	if err == nil || !strings.Contains(err.Error(), "encryption_password") {
		t.Fatalf("BuildRuntime without client key err = %v", err)
	}
}

func TestParseSubscriptionArrayObjectBundleAndLines(t *testing.T) {
	setting := &Settings{
		Type:               urlPayloadTestKind,
		Name:               "ws-route",
		UserID:             "alice",
		ExitNodeID:         "2",
		EncryptionPassword: "alice-key",
		Transport:          json.RawMessage(`{"hash":"abc","user_id":"alice"}`),
	}
	link, err := EncodeURL(setting)
	if err != nil {
		t.Fatalf("encode link: %v", err)
	}

	assertIdentity := func(label string, got []*Settings) {
		t.Helper()
		if len(got) != 1 {
			t.Fatalf("%s: configs = %d, want 1", label, len(got))
		}
		if got[0].UserID != "alice" || got[0].EncryptionPassword != "alice-key" || got[0].ExitNodeID != "2" {
			t.Fatalf("%s: identity = %q/%q/%q", label, got[0].UserID, got[0].EncryptionPassword, got[0].ExitNodeID)
		}
	}

	arrayPayload, err := json.Marshal([]*Settings{setting})
	if err != nil {
		t.Fatal(err)
	}
	got, err := ParseSubscription(arrayPayload)
	if err != nil {
		t.Fatalf("array payload: %v", err)
	}
	assertIdentity("array", got)

	objectPayload, err := json.Marshal(setting)
	if err != nil {
		t.Fatal(err)
	}
	got, err = ParseSubscription(objectPayload)
	if err != nil {
		t.Fatalf("object payload: %v", err)
	}
	assertIdentity("object", got)

	bundlePayload, err := json.Marshal(map[string]any{"name": "bundle", "links": []string{link}})
	if err != nil {
		t.Fatal(err)
	}
	got, err = ParseSubscription(bundlePayload)
	if err != nil {
		t.Fatalf("bundle payload: %v", err)
	}
	assertIdentity("bundle", got)

	got, err = ParseSubscription([]byte(link + "\n" + link))
	if err != nil {
		t.Fatalf("line payload: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("line payload configs = %d, want 2", len(got))
	}
	assertIdentity("line", got[:1])
}

func TestTransportPolicyHelpers(t *testing.T) {
	raw := json.RawMessage(`{"server_url":"wss://example.com","user_id":"alice","multiuser":true,"transports":[{"transport":{"user_id":"bob","multiuser":true}}]}`)
	if got := TransportUserID(raw); got != "alice" {
		t.Fatalf("TransportUserID = %q, want alice", got)
	}
	if !TransportMultiuser(raw) {
		t.Fatal("TransportMultiuser = false, want true")
	}
	if TransportMultiuser(json.RawMessage(`{"multiuser":false}`)) {
		t.Fatal("TransportMultiuser recognised a disabled flag")
	}
}
