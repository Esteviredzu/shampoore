package multipipe

import "testing"

func TestDefaultMultiStrategyIsBond(t *testing.T) {
	if got := DefaultStrategy(); got != "bond" {
		t.Fatalf("DefaultStrategy() = %q, want bond", got)
	}
	if got := strategyOrFallback(""); got != "bond" {
		t.Fatalf("strategyOrFallback(\"\") = %q, want bond", got)
	}
	if got := strategyOrFallback("flowmux"); got != "flowmux" {
		t.Fatalf("explicit flowmux strategy = %q", got)
	}
}
