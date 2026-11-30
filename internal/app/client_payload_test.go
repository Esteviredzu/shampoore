package app

import (
	"encoding/json"
	"testing"
)

func TestClientPayloadDropsServerOnlyAndDefaults(t *testing.T) {
	d := Descriptor{
		Kind: "client_payload_test",
		Fields: []Field{
			{Key: "hash"},
			{Key: "utls_profile", Advanced: true},
			{Key: "room", Default: "room-1"},
			{Key: "worker_batch", ServerOnly: true},
			{Key: "multiuser", Internal: true},
		},
	}
	raw := json.RawMessage(`{
		"hash":"0123456789abcdef0123456789abcdef",
		"utls_profile":"chrome",
		"room":"room-1",
		"worker_batch":200,
		"pipe_queue":65536,
		"users":[{"user_id":"alice"}],
		"multiuser":true
	}`)
	payload, err := d.ClientPayload(raw)
	if err != nil {
		t.Fatalf("client payload: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(payload, &got); err != nil {
		t.Fatal(err)
	}
	if got["hash"] != "0123456789abcdef0123456789abcdef" {
		t.Fatalf("hash missing: %v", got)
	}
	if got["utls_profile"] != "chrome" {
		t.Fatalf("utls_profile missing: %v", got)
	}
	for _, key := range []string{"room", "worker_batch", "pipe_queue", "users", "multiuser"} {
		if _, ok := got[key]; ok {
			t.Fatalf("server/default field %q leaked into the client payload: %v", key, got)
		}
	}
}

func TestClientPayloadKeepsNonDefaultRoom(t *testing.T) {
	d := Descriptor{Fields: []Field{{Key: "room", Default: "room-1"}}}
	payload, err := d.ClientPayload(json.RawMessage(`{"room":"custom"}`))
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(payload, &got); err != nil {
		t.Fatal(err)
	}
	if got["room"] != "custom" {
		t.Fatalf("non-default room was dropped: %v", got)
	}
}
