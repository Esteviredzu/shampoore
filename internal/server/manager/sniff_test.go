package manager

import (
	"testing"

	"github.com/Esteviredzu/shampoore/internal/geofilter"
)

func TestSniffingDefaultsToEnabled(t *testing.T) {
	m := New(t.TempDir(), nil, geofilter.NewFilter(geofilter.ActionBypass), false)
	if !m.sniffing() {
		t.Fatal("SNI/Host inspection must be on by default on the exit")
	}
}

func TestSetSniffingCanDisable(t *testing.T) {
	m := New(t.TempDir(), nil, geofilter.NewFilter(geofilter.ActionBypass), false)
	m.SetSniffing(false)
	if m.sniffing() {
		t.Fatal("SetSniffing(false) did not disable inspection")
	}
	m.SetSniffing(true)
	if !m.sniffing() {
		t.Fatal("SetSniffing(true) did not enable inspection")
	}
}
