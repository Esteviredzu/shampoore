package yandex

import (
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

func TestBrowserMetadataMatchesFingerprint(t *testing.T) {
	cases := []struct {
		profile utlsdial.Profile
		browser string
		version string
		os      string
	}{
		{utlsdial.ProfileChrome, "Chrome", "133.0.0.0", "Windows"},
		{utlsdial.ProfileFirefox, "Firefox", "120.0", "Windows"},
		{utlsdial.ProfileSafari, "Safari", "16.0", "macOS"},
		{utlsdial.ProfileIOS, "Safari", "14", "iOS"},
		{utlsdial.ProfileEdge, "Edge", "133.0.0.0", "Windows"},
	}
	for _, tc := range cases {
		fp := utlsdial.Resolve(tc.profile)
		if got := browserName(fp); got != tc.browser {
			t.Errorf("%s browser = %q, want %q", tc.profile, got, tc.browser)
		}
		if got := browserVersion(fp); got != tc.version {
			t.Errorf("%s version = %q, want %q", tc.profile, got, tc.version)
		}
		if got := browserOS(fp); got != tc.os {
			t.Errorf("%s os = %q, want %q", tc.profile, got, tc.os)
		}
	}
}

func TestBrowserVersionNeverUsesLegacy155(t *testing.T) {
	creds := &Credentials{
		UserAgent: "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.0.0 Safari/537.36",
	}
	client := &BoardClient{creds: creds}
	options := client.makeDashboardOptions()
	device, _ := options["device"].(map[string]any)
	if device == nil {
		t.Fatal("no device metadata")
	}
	if got, _ := device["browserVersion"].(string); strings.TrimSpace(got) == "155" {
		t.Fatalf("legacy browserVersion leaked: %v", device)
	}
	if got, _ := device["browser"].(string); got != "Chrome" {
		t.Fatalf("browser = %v", device["browser"])
	}
	if got, _ := device["os"].(string); got != "Windows" {
		t.Fatalf("os = %v", device["os"])
	}
}
