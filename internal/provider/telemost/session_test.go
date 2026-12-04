package telemost

import (
	"testing"

	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

func TestDesktopProfilesAreDesktopOnly(t *testing.T) {
	if _, ok := desktopProfiles[utlsdial.ProfileIOS]; ok {
		t.Fatal("ios profile must not be allowed for Telemost")
	}
	for _, p := range []utlsdial.Profile{
		utlsdial.ProfileChrome,
		utlsdial.ProfileFirefox,
		utlsdial.ProfileSafari,
		utlsdial.ProfileEdge,
	} {
		if _, ok := desktopProfiles[p]; !ok {
			t.Fatalf("desktop profile %s is missing", p)
		}
	}
}

func TestDesktopProfileFallsBackFromMobile(t *testing.T) {
	if got := desktopProfile("ios"); got != utlsdial.ProfileChrome {
		t.Fatalf("desktopProfile(ios) = %s, want chrome", got)
	}
	if got := desktopProfile("android"); got != utlsdial.ProfileChrome {
		t.Fatalf("desktopProfile(android) = %s, want chrome", got)
	}
	if got := desktopProfile("firefox"); got != utlsdial.ProfileFirefox {
		t.Fatalf("desktopProfile(firefox) = %s", got)
	}
}

func TestDesktopSessionPinsFullHD(t *testing.T) {
	for _, raw := range []string{"", "chrome", "firefox", "safari", "ios"} {
		sess := desktopSession(raw)
		meta := sess.Meta()
		if meta.Screen.Width != 1920 || meta.Screen.Height != 1080 {
			t.Fatalf("profile %q screen = %dx%d, want 1920x1080",
				raw, meta.Screen.Width, meta.Screen.Height)
		}
	}
}

func TestValidateNormalisesMobileProfileToDesktop(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ConferenceLink = "https://telemost.yandex.ru/j/abcdef"
	cfg.UTLSProfile = "ios"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if cfg.UTLSProfile != string(utlsdial.ProfileChrome) {
		t.Fatalf("validate kept profile %q, want chrome", cfg.UTLSProfile)
	}
}
