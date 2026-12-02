package telemost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

const (
	pageOrigin  = "https://telemost.yandex.ru"
	httpTimeout = 20 * time.Second

	telemostAcceptLanguage = "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7"

	maxBootstrapResponseBytes = 4 << 20
)

var apiBase = "https://cloud-api.yandex.ru"

type ICEServer struct {
	URLs       []string `json:"urls"`
	Username   string   `json:"username,omitempty"`
	Credential string   `json:"credential,omitempty"`
}

type ConferenceInfo struct {
	URI              string
	PeerID           string
	RoomID           string
	SessionID        string
	PeerSessionID    string
	Credentials      string
	MediaServerURL   string
	ServiceName      string
	ICEServers       []ICEServer
	StateCheckPeriod time.Duration
}

type bootstrapResult struct {
	info   *ConferenceInfo
	jar    http.CookieJar
	http   *http.Client
	instID string
	fp     utlsdial.Fingerprint
	ua     string
	sess   *stealth.Session
}

func desktopProfile(raw string) utlsdial.Profile {
	profile := utlsdial.NormalizeProfile(utlsdial.Profile(raw))
	switch profile {
	case utlsdial.ProfileEdge, utlsdial.ProfileFirefox, utlsdial.ProfileSafari, utlsdial.ProfileChrome:
		return profile
	default:
		return utlsdial.ProfileChrome
	}
}

func bootstrap(ctx context.Context, cfg *Config) (*bootstrapResult, error) {
	if cfg.LocalSignalingURL != "" {
		return fakeBootstrap(cfg.LocalSignalingURL), nil
	}

	conferenceLink := strings.TrimSpace(cfg.EffectiveConferenceLink())
	if conferenceLink == "" {
		return nil, errors.New("telemost: empty conference link")
	}

	jar, err := cookiejar.New(nil)
	if err != nil {
		return nil, err
	}
	sess := stealth.NewSession(stealth.SessionConfig{Profile: desktopProfile(cfg.UTLSProfile), AcceptLanguage: telemostAcceptLanguage})
	fp := sess.Fingerprint()
	ua := sess.Meta().UserAgent
	httpClient := sess.HTTPClient(stealth.HTTPClientOptions{Timeout: httpTimeout, Jar: jar})

	instID := newUUID()

	pageURL := pageOrigin + "/j/" + extractConferenceID(conferenceLink)
	if err := fetchPage(ctx, httpClient, pageURL, ua); err != nil {
		return nil, fmt.Errorf("telemost: get page: %w", err)
	}
	if err := stealth.SleepCtx(ctx, stealth.Jitter(stealth.JitterSpec{Base: 375 * time.Millisecond, Spread: 0.6, Min: 150 * time.Millisecond, Max: 600 * time.Millisecond})); err != nil {
		return nil, err
	}
	if err := stealth.SleepCtx(ctx, stealth.Jitter(stealth.JitterSpec{Base: 375 * time.Millisecond, Spread: 0.6, Min: 150 * time.Millisecond, Max: 600 * time.Millisecond})); err != nil {
		return nil, err
	}

	info, err := fetchConnectionWithUA(ctx, httpClient, instID, cfg, conferenceLink, ua)
	if err != nil {
		return nil, err
	}

	return &bootstrapResult{
		info:   info,
		jar:    jar,
		http:   httpClient,
		instID: instID,
		fp:     fp,
		ua:     ua,
		sess:   sess,
	}, nil
}

func fakeBootstrap(url string) *bootstrapResult {
	return &bootstrapResult{
		info: &ConferenceInfo{
			PeerID:           newUUID(),
			RoomID:           newUUID(),
			SessionID:        newUUID(),
			PeerSessionID:    newUUID(),
			Credentials:      "local",
			MediaServerURL:   url,
			ServiceName:      "local",
			ICEServers:       nil,
			StateCheckPeriod: 30 * time.Second,
		},
		instID: newUUID(),
		fp:     utlsdial.Resolve(utlsdial.ProfileChrome),
		ua:     utlsdial.Resolve(utlsdial.ProfileChrome).UA,
		sess:   stealth.NewSession(stealth.SessionConfig{Profile: utlsdial.ProfileChrome, AcceptLanguage: telemostAcceptLanguage}),
	}
}

func fetchPage(ctx context.Context, c *http.Client, pageURL, ua string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, pageURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", ua)
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	req.Header.Set("Accept-Language", telemostAcceptLanguage)

	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode >= 400 {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}

func fetchConnection(
	ctx context.Context,
	c *http.Client,
	instID string,
	cfg *Config,
	conferenceLink string,
) (*ConferenceInfo, error) {
	return fetchConnectionWithUA(ctx, c, instID, cfg, conferenceLink, utlsdial.Resolve(desktopProfile(cfg.UTLSProfile)).UA)
}

func fetchConnectionWithUA(
	ctx context.Context,
	c *http.Client,
	instID string,
	cfg *Config,
	conferenceLink string,
	ua string,
) (*ConferenceInfo, error) {
	q := url.Values{}
	q.Set("next_gen_media_platform_allowed", "true")
	q.Set("display_name", cfg.EffectiveDisplayName())
	q.Set("waiting_room_supported", "true")

	path := "/telemost_front/v2/telemost/conferences/" +
		url.QueryEscape(conferenceLink) + "/connection?" + q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiBase+path, nil)
	if err != nil {
		return nil, err
	}

	req.Header.Set("User-Agent", ua)
	req.Header.Set("Accept", "*/*")
	req.Header.Set("Accept-Language", telemostAcceptLanguage)
	req.Header.Set("Referer", pageOrigin+"/")
	req.Header.Set("Origin", pageOrigin)
	req.Header.Set("Client-Instance-Id", instID)
	req.Header.Set("X-Telemost-Client-Version", cfg.AppVersion)
	req.Header.Set("idempotency-key", newUUID())

	resp, err := c.Do(req)
	if err != nil {
		return nil, fmt.Errorf("telemost: connection request: %w", err)
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBootstrapResponseBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxBootstrapResponseBytes {
		return nil, fmt.Errorf("telemost: connection response exceeds %d bytes", maxBootstrapResponseBytes)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("telemost: connection status %d", resp.StatusCode)
	}

	var raw struct {
		ConnectionType string `json:"connection_type"`
		URI            string `json:"uri"`
		RoomID         string `json:"room_id"`
		PeerID         string `json:"peer_id"`
		SessionID      string `json:"session_id"`
		PeerSessionID  string `json:"peer_session_id"`
		Credentials    string `json:"credentials"`
		MediaPlatform  string `json:"media_platform"`
		ClientConfig   struct {
			MediaServerURL        string      `json:"media_server_url"`
			ServiceName           string      `json:"service_name"`
			StateCheckIntervalSec int         `json:"state_check_interval_seconds"`
			ICEServers            []ICEServer `json:"ice_servers"`
		} `json:"client_configuration"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("telemost: parse connection: %w", err)
	}

	if raw.PeerID == "" || raw.Credentials == "" || raw.ClientConfig.MediaServerURL == "" {
		return nil, fmt.Errorf("telemost: incomplete connection response")
	}

	period := time.Duration(raw.ClientConfig.StateCheckIntervalSec) * time.Second
	if period <= 0 {
		period = 30 * time.Second
	}

	return &ConferenceInfo{
		URI:              raw.URI,
		PeerID:           raw.PeerID,
		RoomID:           raw.RoomID,
		SessionID:        raw.SessionID,
		PeerSessionID:    raw.PeerSessionID,
		Credentials:      raw.Credentials,
		MediaServerURL:   raw.ClientConfig.MediaServerURL,
		ServiceName:      raw.ClientConfig.ServiceName,
		ICEServers:       raw.ClientConfig.ICEServers,
		StateCheckPeriod: period,
	}, nil
}

func extractConferenceID(link string) string {
	if link == "" {
		return ""
	}
	u, err := url.Parse(link)
	if err != nil {
		return strings.TrimSpace(link)
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	for i := len(parts) - 1; i >= 0; i-- {
		if parts[i] != "" {
			return parts[i]
		}
	}
	if u.Host == "" {
		return strings.TrimSpace(link)
	}
	return ""
}
