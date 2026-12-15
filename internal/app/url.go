package app

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

const (
	URLScheme      = "shampoore"
	advancedPrefix = "a."

	transportPayloadParam = "t64"

	maxTransportPayloadBytes = 1 << 20
)

func ParseSource(src string) (*Settings, error) {
	src = strings.TrimSpace(src)
	if src == "" {
		return nil, fmt.Errorf("app: empty source")
	}
	if strings.HasPrefix(src, URLScheme+"://") {
		if IsBundle(src) {
			settings, err := ParseSubscriptionSource(src)
			if err != nil {
				return nil, err
			}
			if len(settings) == 0 {
				return nil, fmt.Errorf("app: bundle contains no configurations")
			}
			return settings[0], nil
		}
		return ParseURL(src)
	}
	if strings.HasPrefix(src, "{") {
		var s Settings
		if err := json.Unmarshal([]byte(src), &s); err != nil {
			return nil, fmt.Errorf("app: parse json: %w", err)
		}
		if err := s.ApplyDefaults(); err != nil {
			return nil, err
		}
		s.IPv4Only = IPv4Only
		return &s, nil
	}
	return Load(src)
}

func ParseURL(raw string) (*Settings, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("app: parse url: %w", err)
	}
	if u.Scheme != URLScheme {
		return nil, fmt.Errorf("app: unexpected scheme %q", u.Scheme)
	}

	q := u.Query()

	kind := q.Get("type")
	if kind == "" {
		kind = u.Host
	}
	if kind == "" {
		return nil, fmt.Errorf("app: shampoore url missing type")
	}

	d, ok := DescriptorFor(kind)
	if !ok {
		return nil, fmt.Errorf("app: unknown transport type %q", kind)
	}
	if d.Caps.Link == nil && d.DecodeURL == nil {
		return nil, fmt.Errorf("app: transport %q does not support URL parsing", kind)
	}

	s := defaultSettings()
	if v := q.Get("pw"); v != "" {
		s.EncryptionPassword = v
	}
	if v := q.Get("user_id"); v != "" {
		s.UserID = v
	}
	if v := q.Get("exit_node_id"); v != "" {
		s.ExitNodeID = v
	}
	if u.Fragment != "" {
		s.Name = u.Fragment
	}

	for key, vals := range q {
		if !strings.HasPrefix(key, advancedPrefix) || len(vals) == 0 {
			continue
		}
		realKey := strings.TrimPrefix(key, advancedPrefix)
		if realKey == "" {
			continue
		}
		s.Advanced[realKey] = vals[0]
	}

	data, err := d.DecodeLink(q)
	if err != nil {
		return nil, fmt.Errorf("app: decode transport %q: %w", kind, err)
	}
	if payload := strings.TrimSpace(q.Get(transportPayloadParam)); payload != "" {
		if len(payload) > maxTransportPayloadBytes*4/3+8 {
			return nil, fmt.Errorf("app: transport payload is too large")
		}
		decoded, decodeErr := base64.RawURLEncoding.DecodeString(payload)
		if decodeErr != nil {
			return nil, fmt.Errorf("app: decode transport payload: %w", decodeErr)
		}
		if len(decoded) > maxTransportPayloadBytes {
			return nil, fmt.Errorf("app: transport payload is too large (%d > %d bytes)", len(decoded), maxTransportPayloadBytes)
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(decoded, &obj); err != nil {
			return nil, fmt.Errorf("app: transport payload must be a JSON object: %w", err)
		}
		data = mergeTransportPayload(data, decoded)
	}

	data = SanitizeClientTransportForKind(kind, data)
	s.SetTransportData(kind, data)
	if err := s.Advanced.ValidateAgainstDefaults(d.Defaults); err != nil {
		return nil, fmt.Errorf("app: advanced: %w", err)
	}
	if err := s.ApplyDefaults(); err != nil {
		return nil, err
	}

	return s, nil
}

func EncodeURL(s *Settings) (string, error) {
	kind := s.Type
	if kind == "" {
		return "", fmt.Errorf("app: transport type not set")
	}

	d, ok := DescriptorFor(kind)
	if !ok {
		return "", fmt.Errorf("app: unknown transport type %q", kind)
	}
	if d.Caps.Link == nil && d.EncodeURL == nil {
		return "", fmt.Errorf("app: transport %q does not support URL encoding", kind)
	}

	q := url.Values{}
	q.Set("type", kind)
	if s.EncryptionPassword != "" {
		q.Set("pw", s.EncryptionPassword)
	}
	if s.UserID != "" {
		q.Set("user_id", s.UserID)
	}
	if s.ExitNodeID != "" {
		q.Set("exit_node_id", s.ExitNodeID)
	}

	transport := SanitizeClientTransportForKind(kind, s.Transport)
	if err := d.EncodeLink(transport, q); err != nil {
		return "", fmt.Errorf("app: encode transport %q: %w", kind, err)
	}
	payload, err := d.ClientPayload(transport)
	if err != nil {
		return "", fmt.Errorf("app: filter client transport %q: %w", kind, err)
	}
	encodeTransportPayload(payload, q)

	for k, v := range s.Advanced {
		if k == "" || v == nil {
			continue
		}
		q.Set(advancedPrefix+k, EncodeValue(v))
	}

	out := URLScheme + "://?" + q.Encode()
	if s.Name != "" {
		out += "#" + url.PathEscape(s.Name)
	}
	return out, nil
}

func encodeTransportPayload(raw json.RawMessage, q url.Values) {
	if len(raw) == 0 {
		return
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || len(obj) == 0 {
		return
	}
	missing := make(map[string]json.RawMessage)
	for key, value := range obj {
		if !q.Has(key) {
			missing[key] = value
		}
	}
	if len(missing) == 0 {
		return
	}
	payload, err := json.Marshal(missing)
	if err != nil || len(payload) > maxTransportPayloadBytes {
		return
	}
	q.Set(transportPayloadParam, base64.RawURLEncoding.EncodeToString(payload))
}

func mergeTransportPayload(data, payload json.RawMessage) json.RawMessage {
	var merged map[string]json.RawMessage
	if len(data) > 0 {
		if err := json.Unmarshal(data, &merged); err != nil {
			merged = nil
		}
	}
	if merged == nil {
		merged = make(map[string]json.RawMessage)
	}
	var patch map[string]json.RawMessage
	if err := json.Unmarshal(payload, &patch); err != nil {
		return data
	}
	for key, value := range patch {
		merged[key] = value
	}
	out, err := json.Marshal(merged)
	if err != nil {
		return data
	}
	return out
}

func EncodeValue(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case bool:
		return strconv.FormatBool(x)
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case []string:
		return strings.Join(x, ",")
	case []any:
		parts := make([]string, 0, len(x))
		for _, item := range x {
			parts = append(parts, EncodeValue(item))
		}
		return strings.Join(parts, ",")
	default:
		return fmt.Sprint(v)
	}
}

func NormalizeSchemeURL(value, scheme string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	if strings.HasPrefix(value, "://") {
		value = strings.TrimSpace(strings.TrimPrefix(value, "://"))
	}
	if value == "" || strings.Contains(value, "://") {
		return value
	}
	scheme = strings.TrimSpace(strings.TrimSuffix(scheme, "://"))
	if scheme == "" {
		return value
	}
	return scheme + "://" + value
}

func NormalizeWSURL(domain string) string {
	domain = strings.TrimSpace(domain)
	switch {
	case strings.HasPrefix(domain, "wss://"), strings.HasPrefix(domain, "ws://"):
		return domain
	case strings.HasPrefix(domain, "https://"):
		return "wss://" + strings.TrimPrefix(domain, "https://")
	case strings.HasPrefix(domain, "http://"):
		return "ws://" + strings.TrimPrefix(domain, "http://")
	default:
		return "wss://" + domain
	}
}

func NormalizeHTTPSURL(domain string) string {
	domain = strings.TrimSpace(domain)
	switch {
	case strings.HasPrefix(domain, "https://"), strings.HasPrefix(domain, "http://"):
		return strings.TrimSuffix(domain, "/")
	case strings.HasPrefix(domain, "wss://"):
		return "https://" + strings.TrimPrefix(domain, "wss://")
	case strings.HasPrefix(domain, "ws://"):
		return "http://" + strings.TrimPrefix(domain, "ws://")
	default:
		return "https://" + strings.TrimSuffix(domain, "/")
	}
}

func HostOnly(domain string) string {
	domain = strings.TrimSpace(domain)
	for _, prefix := range []string{"https://", "http://", "wss://", "ws://"} {
		domain = strings.TrimPrefix(domain, prefix)
	}
	return strings.TrimSuffix(domain, "/")
}
