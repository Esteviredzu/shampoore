package app

import (
	"encoding/json"
	"strconv"
)

func (d Descriptor) ClientPayload(raw json.RawMessage) (json.RawMessage, error) {
	if len(raw) == 0 {
		return raw, nil
	}
	clean := SanitizeClientTransportForKind(d.Kind, raw)
	if d.ClientTransport != nil {
		return d.ClientTransport(clean)
	}
	if len(d.Fields) == 0 {

		return clean, nil
	}

	var obj map[string]json.RawMessage
	if err := json.Unmarshal(clean, &obj); err != nil {
		return nil, err
	}
	allowed := make(map[string]Field, len(d.Fields))
	for _, f := range d.Fields {
		if f.Key == "" {
			continue
		}
		allowed[f.Key] = f
	}
	out := make(map[string]json.RawMessage, len(obj))
	for key, value := range obj {
		field, ok := allowed[key]
		if !ok || field.ServerOnly {
			continue
		}
		if fieldValueIsDefault(value, field.Default) {
			continue
		}
		out[key] = value
	}
	return json.Marshal(out)
}

func fieldValueIsDefault(raw json.RawMessage, def string) bool {
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return false
	}
	switch v := value.(type) {
	case nil:
		return true
	case string:
		return v == def
	case bool:
		if def == "" {
			return !v
		}
		parsed, err := strconv.ParseBool(def)
		return err == nil && parsed == v
	case float64:
		if def == "" {
			return v == 0
		}
		parsed, err := strconv.ParseFloat(def, 64)
		return err == nil && parsed == v
	default:
		return false
	}
}
