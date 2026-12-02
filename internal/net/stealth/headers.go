package stealth

import (
	"errors"
	"net/http"
	"net/url"
	"strings"

	"golang.org/x/net/publicsuffix"
)

type RequestKind uint8

const (
	NavDocument RequestKind = iota
	NavSubresource
	NavFetch
	NavWS
)

type HeaderOption func(http.Header)

func WithHeader(name, value string) HeaderOption {
	return func(header http.Header) { header.Set(name, value) }
}

func (s *Session) ApplyHeaders(req *http.Request, kind RequestKind, options ...HeaderOption) error {
	if req == nil {
		return errors.New("stealth: nil request")
	}
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	meta := s.Meta()
	req.Header.Set("User-Agent", meta.UserAgent)
	req.Header.Set("Accept-Language", s.AcceptLanguage())
	req.Header.Set("Accept-Encoding", "gzip, deflate, br, zstd")
	if meta.SecCHUA != "" {
		req.Header.Set("Sec-CH-UA", meta.SecCHUA)
		req.Header.Set("Sec-CH-UA-Mobile", meta.SecCHUAMobile)
		req.Header.Set("Sec-CH-UA-Platform", meta.SecCHUAPlatform)
	}
	switch kind {
	case NavDocument:
		if req.Header.Get("Accept") == "" {
			req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8")
		}
		req.Header.Set("Sec-Fetch-Site", "none")
		req.Header.Set("Sec-Fetch-Mode", "navigate")
		req.Header.Set("Sec-Fetch-Dest", "document")
		req.Header.Set("Sec-Fetch-User", "?1")
		req.Header.Set("Upgrade-Insecure-Requests", "1")
	case NavSubresource:
		if req.Header.Get("Accept") == "" {
			req.Header.Set("Accept", "*/*")
		}
		req.Header.Set("Sec-Fetch-Site", "same-origin")
		req.Header.Set("Sec-Fetch-Mode", "no-cors")
		req.Header.Set("Sec-Fetch-Dest", "script")
	case NavFetch:
		if req.Header.Get("Accept") == "" {
			req.Header.Set("Accept", "*/*")
		}
		req.Header.Set("Sec-Fetch-Site", "same-origin")
		req.Header.Set("Sec-Fetch-Mode", "cors")
		req.Header.Set("Sec-Fetch-Dest", "empty")
	case NavWS:
		if req.Header.Get("Accept") == "" {
			req.Header.Set("Accept", "*/*")
		}
		req.Header.Set("Sec-Fetch-Site", "same-origin")
		req.Header.Set("Sec-Fetch-Mode", "websocket")
		req.Header.Set("Sec-Fetch-Dest", "websocket")
	default:
		return errors.New("stealth: unknown request kind")
	}
	for _, option := range options {
		if option != nil {
			option(req.Header)
		}
	}
	return nil
}

func (s *Session) WSHeaders(rawURL string, extra http.Header) http.Header {
	if s == nil {
		s = NewSession(SessionConfig{})
	}
	u, _ := url.Parse(rawURL)
	h := make(http.Header)
	meta := s.Meta()
	h.Set("User-Agent", meta.UserAgent)
	h.Set("Accept-Language", s.AcceptLanguage())
	h.Set("Accept-Encoding", "gzip, deflate, br, zstd")
	if meta.SecCHUA != "" {
		h.Set("Sec-CH-UA", meta.SecCHUA)
		h.Set("Sec-CH-UA-Mobile", meta.SecCHUAMobile)
		h.Set("Sec-CH-UA-Platform", meta.SecCHUAPlatform)
	}
	h.Set("Cache-Control", "no-cache")
	h.Set("Pragma", "no-cache")
	h.Set("Sec-Fetch-Site", "same-origin")
	h.Set("Sec-Fetch-Mode", "websocket")
	h.Set("Sec-Fetch-Dest", "websocket")
	if u != nil && u.Host != "" {
		origin := originOf(u)
		h.Set("Origin", origin)
		h.Set("Referer", origin+"/")
	}
	for key, values := range extra {
		h[http.CanonicalHeaderKey(key)] = append([]string(nil), values...)
	}
	return h
}

func (s *Session) CheckRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return http.ErrUseLastResponse
	}
	if req == nil || req.URL == nil || len(via) == 0 || via[len(via)-1] == nil || via[len(via)-1].URL == nil {
		return http.ErrUseLastResponse
	}
	if s == nil {
		s = NewSession(SessionConfig{})
	}
	previous := via[len(via)-1]
	previousOrigin, nextOrigin := originOf(previous.URL), originOf(req.URL)
	kind := NavDocument
	if req.Method != http.MethodGet && req.Method != http.MethodHead {
		kind = NavFetch
	}
	if err := s.ApplyHeaders(req, kind); err != nil {
		return err
	}
	fetchSite := "cross-site"
	switch {
	case previousOrigin == nextOrigin:
		fetchSite = "same-origin"
	case sameSite(previous.URL, req.URL):
		fetchSite = "same-site"
	}
	req.Header.Set("Sec-Fetch-Site", fetchSite)
	if previousOrigin != nextOrigin && !sameSite(previous.URL, req.URL) {
		req.Header.Del("Origin")
	} else {
		req.Header.Set("Origin", previousOrigin)
	}
	req.Header.Set("Referer", previous.URL.String())
	return nil
}

func originOf(u *url.URL) string {
	if u == nil || u.Host == "" {
		return ""
	}
	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Host)
	if strings.HasSuffix(host, ":443") && (scheme == "https" || scheme == "wss") {
		host = strings.TrimSuffix(host, ":443")
	}
	if strings.HasSuffix(host, ":80") && (scheme == "http" || scheme == "ws") {
		host = strings.TrimSuffix(host, ":80")
	}
	if scheme == "wss" {
		scheme = "https"
	} else if scheme == "ws" {
		scheme = "http"
	}
	return scheme + "://" + host
}

func sameSite(a, b *url.URL) bool {
	if a == nil || b == nil || !strings.EqualFold(a.Scheme, b.Scheme) {
		return false
	}
	hostA, hostB := strings.ToLower(a.Hostname()), strings.ToLower(b.Hostname())
	if hostA == hostB {
		return true
	}
	siteA, errA := publicsuffix.EffectiveTLDPlusOne(hostA)
	siteB, errB := publicsuffix.EffectiveTLDPlusOne(hostB)
	return errA == nil && errB == nil && siteA == siteB
}
