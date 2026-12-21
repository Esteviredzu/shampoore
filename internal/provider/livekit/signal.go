package livekit

import (
	"strings"
	"sync/atomic"

	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

const (
	defaultUTLSProfile = "chrome"

	clientSDKJS = "js"

	webClientProtocol = 12
)

type browserIdentity struct {
	Profile        utlsdial.Profile
	SDK            string
	OS             string
	Browser        string
	BrowserVersion string
}

func resolveProfile(raw string) utlsdial.Profile {
	profile := utlsdial.NormalizeProfile(utlsdial.Profile(strings.TrimSpace(raw)))
	if profile == utlsdial.ProfileRandom {
		profile = utlsdial.ProfileChrome
	}
	return profile
}

func browserIdentityFor(profile utlsdial.Profile) browserIdentity {
	identity := browserIdentity{
		Profile: profile,
		SDK:     clientSDKJS,
		OS:      "Windows",
		Browser: "Chrome",

		BrowserVersion: "133",
	}
	switch profile {
	case utlsdial.ProfileFirefox:
		identity.Browser = "Firefox"
		identity.BrowserVersion = "135"
	case utlsdial.ProfileSafari:
		identity.Browser = "Safari"
		identity.BrowserVersion = "18"
		identity.OS = "macOS"
	case utlsdial.ProfileIOS:
		identity.Browser = "Mobile Safari"
		identity.BrowserVersion = "18"
		identity.OS = "iOS"
	case utlsdial.ProfileEdge:
		identity.Browser = "Edge"
		identity.BrowserVersion = "133"
	}
	return identity
}

type signalSession struct {
	session *stealth.Session
	profile utlsdial.Profile

	signalURL string
}

func newSignalSession(rawProfile, signalURL string) *signalSession {
	profile := resolveProfile(rawProfile)
	sess := stealth.NewSession(stealth.SessionConfig{Profile: profile})
	return &signalSession{
		session:   sess,
		profile:   profile,
		signalURL: signalURL,
	}
}

func (s *signalSession) fingerprint() utlsdial.Fingerprint {
	if s == nil {
		return utlsdial.Resolve(utlsdial.ProfileChrome)
	}
	return s.session.Fingerprint()
}

var currentSignal atomic.Pointer[signalSession]

func setCurrentSignalSession(session *signalSession) {
	currentSignal.Store(session)
}
