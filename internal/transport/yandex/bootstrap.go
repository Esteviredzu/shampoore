package yandex

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Esteviredzu/shampoore/internal/names"
	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

var (
	boardOrigin = "https://boards.yandex.ru"
)

const (
	httpTimeout = 20 * time.Second

	yandexAcceptLanguage = "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7"
)

var (
	browserVersionRE = regexp.MustCompile(`(?i)(?:Chrome|Firefox|Version|Edg|OPR)/([0-9][0-9._]*)`)
	yandexOS         = []struct {
		needle string
		name   string
	}{
		{"iphone", "iOS"},
		{"ipad", "iPadOS"},
		{"android", "Android"},
		{"windows", "Windows"},
		{"mac", "macOS"},
		{"linux", "Linux"},
	}
)

func browserName(fp utlsdial.Fingerprint) string {
	return browserNameForUA(fp.UA)
}

func browserNameForUA(ua string) string {
	ua = strings.ToLower(ua)
	switch {
	case strings.Contains(ua, "edg/"):
		return "Edge"
	case strings.Contains(ua, "firefox/"):
		return "Firefox"
	case strings.Contains(ua, "chrome/") || strings.Contains(ua, "crios/"):
		return "Chrome"
	case strings.Contains(ua, "safari/"):
		return "Safari"
	default:
		return "Chrome"
	}
}

func browserVersion(fp utlsdial.Fingerprint) string {
	return browserVersionForUA(fp.UA, fp.Hello.Version)
}

func browserVersionForUA(ua, helloVersion string) string {
	if versions := browserVersionRE.FindStringSubmatch(ua); len(versions) == 2 {
		return strings.ReplaceAll(versions[1], "_", ".")
	}
	if helloVersion != "" {
		return helloVersion
	}
	return "133.0.0.0"
}

func browserOS(fp utlsdial.Fingerprint) string {
	return browserOSForUA(fp.UA)
}

func browserOSForUA(ua string) string {
	ua = strings.ToLower(ua)
	for _, entry := range yandexOS {
		if strings.Contains(ua, entry.needle) {
			return entry.name
		}
	}
	return "Windows"
}

type Credentials struct {
	Cookie          string
	Session         string
	Dashboard       string
	Presentation    string
	Participant     string
	UserHash        string
	Intermediate    string
	ParticipantName string

	UserAgent      string
	Browser        string
	BrowserVersion string
	OS             string
	session        *stealth.Session
}

func Bootstrap(ctx context.Context, hash, utlsProfile string) (*Credentials, error) {
	hash = NormalizeBoardHash(hash)
	if !isValidHash(hash) {
		return nil, fmt.Errorf("invalid board hash: %q", hash)
	}

	chosenName := names.Random()
	sess := stealth.NewSession(stealth.SessionConfig{Profile: utlsdial.Profile(utlsProfile), AcceptLanguage: yandexAcceptLanguage})
	fp := sess.Fingerprint()
	ua := sess.Meta().UserAgent
	guestURL := boardOrigin + "/guest/?hash=" + hash

	jar, _ := cookiejar.New(nil)
	client := sess.HTTPClient(stealth.HTTPClientOptions{Timeout: httpTimeout, Jar: jar, HTTP1Only: true})

	cookieHeader, tokenValue, err := requestGuestToken(
		ctx, client, guestURL, hash, chosenName, ua,
	)
	if err != nil {
		return nil, err
	}

	payload, err := decodeJWTPayload(tokenValue)
	if err != nil {
		return nil, err
	}

	userHash, _ := payload["u"].(string)
	if userHash == "" {
		userHash = uuid.NewString()
	}

	jwtName, _ := payload["n"].(string)
	participantName := jwtName
	if participantName == "" {
		participantName = chosenName
	}

	return &Credentials{
		Cookie:          cookieHeader,
		Session:         uuid.NewString(),
		Dashboard:       hash,
		Presentation:    hash,
		Participant:     uuid.NewString(),
		UserHash:        userHash,
		Intermediate:    uuid.NewString(),
		ParticipantName: participantName,
		UserAgent:       ua,
		Browser:         browserName(fp),
		BrowserVersion:  browserVersion(fp),
		OS:              browserOS(fp),
		session:         sess,
	}, nil
}

func requestGuestToken(
	ctx context.Context,
	client *http.Client,
	guestURL string,
	presentation string,
	name string,
	ua string,
) (string, string, error) {
	getReq, err := http.NewRequestWithContext(ctx, http.MethodGet, guestURL, nil)
	if err != nil {
		return "", "", err
	}
	getReq.Header.Set("User-Agent", ua)
	getReq.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8")
	getReq.Header.Set("Accept-Language", yandexAcceptLanguage)
	getReq.Header.Set("Cache-Control", "no-cache")
	getReq.Header.Set("Pragma", "no-cache")
	getReq.Header.Set("Sec-Fetch-Site", "none")
	getReq.Header.Set("Sec-Fetch-Mode", "navigate")
	getReq.Header.Set("Sec-Fetch-Dest", "document")
	getReq.Header.Set("Sec-Fetch-User", "?1")
	getReq.Header.Set("Upgrade-Insecure-Requests", "1")

	getResp, err := client.Do(getReq)
	if err != nil {
		return "", "", fmt.Errorf("GET %s: %w", guestURL, err)
	}
	io.Copy(io.Discard, getResp.Body)
	getResp.Body.Close()

	if getResp.StatusCode >= 400 {
		return "", "", fmt.Errorf("GET %s -> %d", guestURL, getResp.StatusCode)
	}
	if err := stealth.SleepCtx(ctx, stealth.Jitter(stealth.JitterSpec{Base: 375 * time.Millisecond, Spread: 0.6, Min: 150 * time.Millisecond, Max: 600 * time.Millisecond})); err != nil {
		return "", "", err
	}

	inner := map[string]string{"name": name, "hash": presentation}
	innerJSON, err := json.Marshal(inner)
	if err != nil {
		return "", "", err
	}
	contentB64 := base64.StdEncoding.EncodeToString(innerJSON)

	body := map[string]string{
		"action":  "request-guest-token",
		"content": contentB64,
	}
	bodyJSON, err := json.Marshal(body)
	if err != nil {
		return "", "", err
	}

	postReq, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		boardOrigin+"/api",
		strings.NewReader(string(bodyJSON)),
	)
	if err != nil {
		return "", "", err
	}
	postReq.Header.Set("User-Agent", ua)
	postReq.Header.Set("Content-Type", "application/json")
	postReq.Header.Set("X-Requested-With", "XMLHttpRequest")
	postReq.Header.Set("Origin", boardOrigin)
	postReq.Header.Set("Referer", guestURL)
	postReq.Header.Set("Accept", "application/json, text/javascript, */*; q=0.01")
	postReq.Header.Set("Accept-Language", yandexAcceptLanguage)
	postReq.Header.Set("Cache-Control", "no-cache")
	postReq.Header.Set("Pragma", "no-cache")
	postReq.Header.Set("Sec-Fetch-Site", "same-origin")
	postReq.Header.Set("Sec-Fetch-Mode", "cors")
	postReq.Header.Set("Sec-Fetch-Dest", "empty")

	postResp, err := client.Do(postReq)
	if err != nil {
		return "", "", fmt.Errorf("POST %s/api: %w", boardOrigin, err)
	}
	io.Copy(io.Discard, postResp.Body)
	postResp.Body.Close()

	if postResp.StatusCode >= 400 {
		return "", "", fmt.Errorf("POST %s/api -> %d", boardOrigin, postResp.StatusCode)
	}

	tokenValue := findTokenCookie(client.Jar, presentation)
	if tokenValue == "" {
		return "", "", fmt.Errorf("cookie token_%s not found", presentation)
	}

	cookieHeader := buildCookieHeader(client.Jar)
	return cookieHeader, tokenValue, nil
}

func findTokenCookie(jar http.CookieJar, presentation string) string {
	wanted := "token_" + presentation
	u, _ := url.Parse(boardOrigin)
	for _, c := range jar.Cookies(u) {
		if c.Name == wanted {
			return c.Value
		}
	}
	return ""
}

func buildCookieHeader(jar http.CookieJar) string {
	u, _ := url.Parse(boardOrigin)
	cookies := jar.Cookies(u)
	parts := make([]string, 0, len(cookies))
	for _, c := range cookies {
		parts = append(parts, c.Name+"="+c.Value)
	}
	return strings.Join(parts, "; ")
}

func decodeJWTPayload(token string) (map[string]any, error) {
	parts := strings.Split(token, ".")
	if len(parts) < 2 {
		return nil, fmt.Errorf("token is not a JWT")
	}

	padded := parts[1]
	if mod := len(padded) % 4; mod != 0 {
		padded += strings.Repeat("=", 4-mod)
	}

	raw, err := base64.URLEncoding.DecodeString(padded)
	if err != nil {
		return nil, fmt.Errorf("invalid JWT base64: %w", err)
	}

	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, fmt.Errorf("invalid JWT JSON: %w", err)
	}
	return payload, nil
}
