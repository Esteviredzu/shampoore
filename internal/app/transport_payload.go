package app

import "encoding/json"

var clientInternalTransportKeys = map[string]struct{}{
	"users":               {},
	"multiuser":           {},
	"encryption_password": {},
	"exit_node_id":        {},

	"decoy_repo_url": {},
	"board_url":      {},
}

func SanitizeClientTransport(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return raw
	}
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return raw
	}
	clean, changed := sanitizeTransportValue(value)
	if !changed {
		return raw
	}
	out, err := json.Marshal(clean)
	if err != nil {
		return raw
	}
	return out
}

func sanitizeTransportValue(value any) (any, bool) {
	switch v := value.(type) {
	case map[string]any:
		changed := false
		for key, item := range v {
			if _, strip := clientInternalTransportKeys[key]; strip {
				delete(v, key)
				changed = true
				continue
			}
			clean, itemChanged := sanitizeTransportValue(item)
			if itemChanged {
				v[key] = clean
				changed = true
			}
		}
		return v, changed
	case []any:
		changed := false
		for i, item := range v {
			clean, itemChanged := sanitizeTransportValue(item)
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
