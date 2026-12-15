package app

import (
	"bytes"
	"compress/zlib"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"strings"
)

const (
	maxBundleCompressed = 16 << 20

	maxBundleInflated = 8 << 20
)

func EncodeBundle(settings []Settings) (string, error) {
	if len(settings) == 0 {
		return "", fmt.Errorf("app: bundle contains no configurations")
	}
	minified := make([]Settings, 0, len(settings))
	for i := range settings {
		s := settings[i]
		copy := s
		copy.Advanced = minifyAdvanced(s.Advanced)
		minified = append(minified, copy)
	}
	raw, err := json.Marshal(minified)
	if err != nil {
		return "", fmt.Errorf("app: bundle: %w", err)
	}
	var buf bytes.Buffer
	zw := zlib.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		return "", fmt.Errorf("app: bundle compress: %w", err)
	}
	if err := zw.Close(); err != nil {
		return "", fmt.Errorf("app: bundle compress: %w", err)
	}
	return URLScheme + "://" + base64.RawURLEncoding.EncodeToString(buf.Bytes()), nil
}

func EncodeBundleLink(s *Settings) (string, error) {
	if s == nil {
		return "", fmt.Errorf("app: bundle settings are nil")
	}
	link, err := EncodeBundle([]Settings{*s})
	if err != nil {
		return "", err
	}
	if name := strings.TrimSpace(s.Name); name != "" {
		link += "#" + url.PathEscape(name)
	}
	return link, nil
}

func splitBundleFragment(payload string) string {
	if i := strings.IndexByte(payload, '#'); i >= 0 {
		return payload[:i]
	}
	return payload
}

func IsBundle(src string) bool {
	src = strings.TrimSpace(src)
	prefix := URLScheme + "://"
	if !strings.HasPrefix(strings.ToLower(src), prefix) {
		return false
	}
	rest := strings.TrimSpace(src[len(prefix):])
	if rest == "" {
		return false
	}

	switch rest[0] {
	case '?', '#', '&':
		return false
	}
	return true
}

func DecodeBundle(src string) ([]Settings, error) {
	src = strings.TrimSpace(src)
	if !IsBundle(src) {
		return nil, fmt.Errorf("app: not a bundle link")
	}
	payload := strings.TrimSpace(src[len(URLScheme+"://"):])

	payload = splitBundleFragment(payload)
	if len(payload) > maxBundleCompressed*4/3+8 {
		return nil, fmt.Errorf("app: bundle payload is too large")
	}
	compressed, err := base64.RawURLEncoding.DecodeString(payload)
	if err != nil {

		if padded, padErr := base64.URLEncoding.DecodeString(payload); padErr == nil {
			compressed = padded
		} else {
			return nil, fmt.Errorf("app: bundle base64: %w", err)
		}
	}
	if len(compressed) == 0 {
		return nil, fmt.Errorf("app: bundle payload is empty")
	}
	if len(compressed) > maxBundleCompressed {
		return nil, fmt.Errorf("app: bundle payload is too large (%d > %d bytes)", len(compressed), maxBundleCompressed)
	}

	zr, err := zlib.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return nil, fmt.Errorf("app: bundle zlib: %w", err)
	}
	defer zr.Close()

	raw, err := io.ReadAll(io.LimitReader(zr, maxBundleInflated+1))
	if err != nil {
		return nil, fmt.Errorf("app: bundle inflate: %w", err)
	}
	if len(raw) > maxBundleInflated {
		return nil, fmt.Errorf("app: bundle is too large after decompression (limit %d bytes)", maxBundleInflated)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, fmt.Errorf("app: bundle contains no configurations")
	}
	parsed, err := ParseSubscription(raw)
	if err != nil {
		return nil, err
	}
	out := make([]Settings, 0, len(parsed))
	for _, s := range parsed {
		if s == nil {
			continue
		}
		out = append(out, *s)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("app: bundle contains no configurations")
	}
	return out, nil
}

func ValidateClientIdentity(s *Settings) error {
	if s == nil {
		return fmt.Errorf("app: settings are nil")
	}
	userID := strings.TrimSpace(s.UserID)
	if userID == "" {
		userID = TransportUserIDForKind(s.TransportKind(), s.Transport)
	}
	if userID != "" && strings.TrimSpace(s.EncryptionPassword) == "" {
		return fmt.Errorf("user %q has no encryption_password", userID)
	}
	return nil
}

func minifyAdvanced(values Values) Values {
	if len(values) == 0 {
		return nil
	}
	defaults := defaultAdvanced()
	out := make(Values, len(values))
	for key, value := range values {
		if value == nil {
			continue
		}
		if def, ok := defaults[key]; ok && sameValue(def, value) {
			continue
		}
		out[key] = value
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func sameValue(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return EncodeValue(a) == EncodeValue(b)
}
