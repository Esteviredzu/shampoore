package sobj

import (
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
)

func TestEngineIsRegistered(t *testing.T) {
	info, ok := app.EngineFor(Kind)
	if !ok {
		t.Fatalf("engine %q is not registered", Kind)
	}
	if info.DisplayName == "" {
		t.Fatalf("engine %q has an empty display name", Kind)
	}
	if err := Register(); err != nil {
		t.Fatalf("repeat registration must be idempotent: %v", err)
	}
}
