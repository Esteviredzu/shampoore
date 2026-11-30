package auth

import (
	"errors"
	"testing"
	"time"
)

func TestNewPasswordResolver(t *testing.T) {
	resolve := NewPasswordResolver([]UserSpec{
		{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key"},
		{UserID: "legacy", Enabled: true},
		{UserID: "disabled", Enabled: false, EncryptionPassword: "x"},
		{UserID: "expired", Enabled: true, ExpiresAt: time.Now().Add(-time.Hour), EncryptionPassword: "x"},
	}, "fallback-key")

	if key, err := resolve("alice"); err != nil || key != "alice-key" {
		t.Fatalf("alice = %q, %v", key, err)
	}
	if key, err := resolve("legacy"); err != nil || key != "fallback-key" {
		t.Fatalf("legacy = %q, %v", key, err)
	}
	if _, err := resolve("missing"); !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("missing error = %v", err)
	}
	if _, err := resolve("disabled"); !errors.Is(err, ErrUserDisabled) {
		t.Fatalf("disabled error = %v", err)
	}
	if _, err := resolve("expired"); !errors.Is(err, ErrUserExpired) {
		t.Fatalf("expired error = %v", err)
	}

	empty := NewPasswordResolver(nil, "shared-key")
	if key, err := empty("anyone"); err != nil || key != "shared-key" {
		t.Fatalf("legacy empty resolver = %q, %v", key, err)
	}
}

func TestRegistryPasswordResolverTracksLiveChanges(t *testing.T) {
	registry := NewRegistry()
	resolve := NewRegistryPasswordResolver(registry, "fallback-key")
	if key, err := resolve("alice"); err != nil || key != "fallback-key" {
		t.Fatalf("empty registry = %q, %v", key, err)
	}
	if err := registry.Replace([]UserSpec{{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key"}}); err != nil {
		t.Fatal(err)
	}
	if key, err := resolve("alice"); err != nil || key != "alice-key" {
		t.Fatalf("alice = %q, %v", key, err)
	}

	if err := registry.Replace([]UserSpec{
		{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key-2"},
		{UserID: "bob", Enabled: true, EncryptionPassword: "bob-key"},
	}); err != nil {
		t.Fatal(err)
	}
	if key, err := resolve("alice"); err != nil || key != "alice-key-2" {
		t.Fatalf("rotated alice = %q, %v", key, err)
	}
	if key, err := resolve("bob"); err != nil || key != "bob-key" {
		t.Fatalf("new bob = %q, %v", key, err)
	}
	if err := registry.Replace([]UserSpec{{UserID: "alice", Enabled: false, EncryptionPassword: "alice-key-3"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := resolve("alice"); !errors.Is(err, ErrUserDisabled) {
		t.Fatalf("disabled alice error = %v", err)
	}
	if _, err := resolve("bob"); !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("removed bob error = %v", err)
	}
}

func TestRegistryEncryptionPassword(t *testing.T) {
	registry := NewRegistry()
	if err := registry.Upsert(UserSpec{UserID: "alice", Enabled: true, EncryptionPassword: "alice-key"}); err != nil {
		t.Fatal(err)
	}
	if err := registry.Upsert(UserSpec{UserID: "bob", Enabled: false, EncryptionPassword: "bob-key"}); err != nil {
		t.Fatal(err)
	}
	if key, err := registry.EncryptionPassword("alice"); err != nil || key != "alice-key" {
		t.Fatalf("alice key = %q, %v", key, err)
	}
	if _, err := registry.EncryptionPassword("bob"); !errors.Is(err, ErrUserDisabled) {
		t.Fatalf("bob error = %v", err)
	}
	if _, err := registry.EncryptionPassword("missing"); !errors.Is(err, ErrUserNotFound) {
		t.Fatalf("missing error = %v", err)
	}
}
