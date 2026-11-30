package app

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

func ParseSubscription(raw []byte) ([]*Settings, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("app: subscription payload is empty")
	}
	switch trimmed[0] {
	case '[':
		var entries []json.RawMessage
		if err := json.Unmarshal(trimmed, &entries); err != nil {
			return nil, fmt.Errorf("app: subscription array: %w", err)
		}
		if len(entries) == 0 {
			return nil, fmt.Errorf("app: subscription contains no configurations")
		}
		out := make([]*Settings, 0, len(entries))
		for i, entry := range entries {
			s, err := decodeSubscriptionSettings(entry)
			if err != nil {
				return nil, fmt.Errorf("app: subscription config %d: %w", i, err)
			}
			out = append(out, s)
		}
		return out, nil
	case '{':
		var probe map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &probe); err != nil {
			return nil, fmt.Errorf("app: subscription object: %w", err)
		}
		if linksRaw, ok := probe["links"]; ok {
			var links []string
			if err := json.Unmarshal(linksRaw, &links); err != nil {
				return nil, fmt.Errorf("app: subscription bundle links: %w", err)
			}
			return parseLinkList(links)
		}
		s, err := decodeSubscriptionSettings(trimmed)
		if err != nil {
			return nil, err
		}
		return []*Settings{s}, nil
	default:
		lines := strings.Split(string(trimmed), "\n")
		return parseLinkList(lines)
	}
}

func ParseSubscriptionSource(src string) ([]*Settings, error) {
	src = strings.TrimSpace(src)
	if strings.HasPrefix(src, URLScheme+"://") {
		s, err := ParseURL(src)
		if err != nil {
			return nil, err
		}
		return []*Settings{s}, nil
	}
	return ParseSubscription([]byte(src))
}

func parseLinkList(values []string) ([]*Settings, error) {
	out := make([]*Settings, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if !strings.HasPrefix(value, URLScheme+"://") {
			return nil, fmt.Errorf("app: subscription link %q does not use the %s:// scheme", value, URLScheme)
		}
		s, err := ParseURL(value)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("app: subscription contains no configurations")
	}
	return out, nil
}

func decodeSubscriptionSettings(raw json.RawMessage) (*Settings, error) {
	s := &Settings{IPv4Only: IPv4Only}
	if err := json.Unmarshal(raw, s); err != nil {
		return nil, err
	}
	if err := s.ApplyDefaults(); err != nil {
		return nil, err
	}
	s.IPv4Only = IPv4Only
	return s, nil
}

func TransportUserID(raw json.RawMessage) string {
	value := transportField(raw, "user_id")
	text, _ := value.(string)
	return strings.TrimSpace(text)
}

func TransportMultiuser(raw json.RawMessage) bool {
	return transportMultiuserValue(raw)
}

func transportMultiuserValue(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return false
	}
	return multiuserInValue(value)
}

func multiuserInValue(value any) bool {
	switch v := value.(type) {
	case map[string]any:
		if enabled, ok := v["multiuser"].(bool); ok && enabled {
			return true
		}
		for _, item := range v {
			if multiuserInValue(item) {
				return true
			}
		}
	case []any:
		for _, item := range v {
			if multiuserInValue(item) {
				return true
			}
		}
	}
	return false
}

func transportField(raw json.RawMessage, key string) any {
	if len(raw) == 0 {
		return nil
	}
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil
	}
	return fieldInValue(value, key)
}

func fieldInValue(value any, key string) any {
	switch v := value.(type) {
	case map[string]any:
		if item, ok := v[key]; ok {
			return item
		}
		for _, item := range v {
			if found := fieldInValue(item, key); found != nil {
				return found
			}
		}
	case []any:
		for _, item := range v {
			if found := fieldInValue(item, key); found != nil {
				return found
			}
		}
	}
	return nil
}
