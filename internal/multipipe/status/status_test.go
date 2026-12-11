package status

import (
	"fmt"
	"strings"
	"testing"
)

func TestCleanNameStripsIndexPrefix(t *testing.T) {
	cases := map[string]string{
		"0-raw_ws":               "raw_ws",
		"12-transport_b_channel": "transport_b_channel",
		"raw_ws":                 "raw_ws",
		"silo":                   "silo",
		"0-":                     "0-",
		"-raw_ws":                "-raw_ws",
		"a-b":                    "a-b",
		"":                       "",
	}
	for in, want := range cases {
		if got := CleanName(in); got != want {
			t.Errorf("CleanName(%q) = %q, want %q", in, got, want)
		}
		if got := Canonical(in); got != want {
			t.Errorf("Canonical(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestLabelAndCanonicalRoundTrip(t *testing.T) {
	kinds := []string{"raw_ws", "jellyfin", "livekit", "silo", "yandex_telemost_raw"}
	for i, kind := range kinds {
		label := Label(i, kind)
		if !strings.HasPrefix(label, fmt.Sprintf("%d-", i)) {
			t.Fatalf("Label(%d, %q) = %q, want the %d- prefix", i, kind, label, i)
		}
		if got := Canonical(label); got != kind {
			t.Fatalf("Canonical(%q) = %q, want %q", label, got, kind)
		}
	}

	if got := Label(3, "  silo  "); got != "3-silo" {
		t.Fatalf("Label trims the kind: %q", got)
	}
}

func TestCanonicalNeverInventsAName(t *testing.T) {
	cases := map[string]string{
		"0-raw_ws":  "raw_ws",
		"raw_ws":    "raw_ws",
		"silo":      "silo",
		"ws":        "ws",
		"livekit":   "livekit",
		"0-":        "0-",
		"-raw_ws":   "-raw_ws",
		"a-b":       "a-b",
		"0-9-silo":  "9-silo",
		"":          "",
		"  silo  ":  "silo",
		"1-livekit": "livekit",
	}
	for in, want := range cases {
		if got := Canonical(in); got != want {
			t.Errorf("Canonical(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestDisplayNamesKeepsDistinctKinds(t *testing.T) {
	got := DisplayNames([]string{"0-raw_ws", "1-silo", "2-livekit", "3-jellyfin"})
	want := []string{"raw_ws", "silo", "livekit", "jellyfin"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("DisplayNames = %v, want %v", got, want)
	}

	dup := DisplayNames([]string{"0-raw_ws", "1-raw_ws", "2-silo", "3-raw_ws"})
	if dup[0] != "raw_ws" || dup[1] != "raw_ws#2" || dup[2] != "silo" || dup[3] != "raw_ws#3" {
		t.Fatalf("duplicate kinds = %v", dup)
	}
	for _, name := range dup {
		if strings.HasPrefix(name, "0-") || strings.HasPrefix(name, "1-") {
			t.Fatalf("DisplayNames reintroduced an index prefix: %q", name)
		}
	}

	if got := DisplayNames(nil); len(got) != 0 {
		t.Fatalf("DisplayNames(nil) = %v", got)
	}
}

func TestStateTablesAgree(t *testing.T) {
	for name, code := range StateCodes {
		if int(code) >= len(StateNames) {
			t.Fatalf("%q maps to out-of-range code %d", name, code)
		}
		if StateNames[code] != name {
			t.Errorf("StateNames[%d] = %q, want %q", code, StateNames[code], name)
		}
	}
	if len(StateNames) != len(StateCodes) {
		t.Fatalf("StateNames has %d entries, StateCodes %d", len(StateNames), len(StateCodes))
	}
}

func TestNewHasEmptySubflowList(t *testing.T) {
	snap := New(ModeBond)
	if snap.Mode != ModeBond {
		t.Fatalf("mode = %q", snap.Mode)
	}
	if snap.Subflows == nil {
		t.Fatal("subflows must be a non-nil slice so the JSON is []")
	}
	if len(snap.Subflows) != 0 {
		t.Fatalf("subflows = %d, want 0", len(snap.Subflows))
	}
}
