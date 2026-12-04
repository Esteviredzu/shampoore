package app

import "encoding/json"

var baseClientInternalKeys = map[string]struct{}{
	"users":               {},
	"multiuser":           {},
	"encryption_password": {},
	"exit_node_id":        {},
}

var legacyServerOnlyKeys = map[string]struct{}{
	"decoy_repo_url": {},
	"board_url":      {},
}

func clientInternalKeys(kind string) map[string]struct{} {
	out := make(map[string]struct{}, len(baseClientInternalKeys)+len(legacyServerOnlyKeys)+4)
	for key := range baseClientInternalKeys {
		out[key] = struct{}{}
	}
	for key := range legacyServerOnlyKeys {
		out[key] = struct{}{}
	}
	if d, ok := DescriptorFor(kind); ok {
		for _, f := range d.Fields {
			if f.Key == "" {
				continue
			}
			if f.ServerOnly || f.Role == RoleServerOnly || f.Role == RoleMultiuser || f.Role == RoleDecoyRepo {
				out[f.Key] = struct{}{}
			}
		}
	}
	return out
}

func SanitizeClientTransport(raw json.RawMessage) json.RawMessage {
	return sanitizeClientTransport("", raw)
}

func sanitizeClientTransport(kind string, raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return raw
	}
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return raw
	}
	keys := clientInternalKeys(kind)
	clean, changed := sanitizeTransportValue(value, keys)
	if !changed {
		return raw
	}
	out, err := json.Marshal(clean)
	if err != nil {
		return raw
	}
	return out
}

func sanitizeTransportValue(value any, strip map[string]struct{}) (any, bool) {
	switch v := value.(type) {
	case map[string]any:
		changed := false
		for key, item := range v {
			if _, blocked := strip[key]; blocked {
				delete(v, key)
				changed = true
				continue
			}
			clean, itemChanged := sanitizeTransportValue(item, strip)
			if itemChanged {
				v[key] = clean
				changed = true
			}
		}
		return v, changed
	case []any:
		changed := false
		for i, item := range v {
			clean, itemChanged := sanitizeTransportValue(item, strip)
			if itemChanged {
				v[i] = clean
				changed = true
			}
		}
		return v, changed
	default:
		return value, false
	}
}

func SanitizeClientTransportForKind(kind string, raw json.RawMessage) json.RawMessage {
	return sanitizeClientTransport(kind, raw)
}
