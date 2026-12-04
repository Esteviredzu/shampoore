package telemost

import (
	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

var desktopScreen = stealth.Screen{Width: 1920, Height: 1080}

var desktopProfiles = map[utlsdial.Profile]struct{}{
	utlsdial.ProfileChrome:  {},
	utlsdial.ProfileFirefox: {},
	utlsdial.ProfileSafari:  {},
	utlsdial.ProfileEdge:    {},
}

func desktopSession(raw string) *stealth.Session {
	return stealth.NewSession(stealth.SessionConfig{
		Profile:        desktopProfile(raw),
		AcceptLanguage: telemostAcceptLanguage,
		Screen:         &desktopScreen,
	})
}
