package panelstore

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/capability"
)

func randomHex(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("panelstore: random: %w", err)
	}
	return hex.EncodeToString(buf), nil
}

func randomBase64(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("panelstore: random: %w", err)
	}
	return base64.StdEncoding.EncodeToString(buf), nil
}

func generateSecret(gen capability.SecretGenerator) (string, error) {
	switch gen.Kind {
	case "literal":
		return gen.Prefix, nil
	case "base64":
		value, err := randomBase64(gen.Bytes)
		if err != nil {
			return "", err
		}
		return gen.Prefix + value, nil
	case "hex", "":
		value, err := randomHex(gen.Bytes)
		if err != nil {
			return "", err
		}
		return gen.Prefix + value, nil
	default:
		value, err := randomHex(24)
		if err != nil {
			return "", err
		}
		return gen.Prefix + value, nil
	}
}

func ensureSecrets(n *Node, policy TransportPolicy) error {
	if n.NodeSecret == "" {
		secret, err := randomHex(32)
		if err != nil {
			return err
		}
		n.NodeSecret = secret
	}
	if n.GeneratedSecrets == nil {
		n.GeneratedSecrets = map[string]string{}
	}
	if strings.TrimSpace(n.GeneratedSecrets["encryption_password"]) == "" {
		value, err := generateSecret(capability.SecretGenerator{Kind: "hex", Bytes: 32})
		if err != nil {
			return err
		}
		n.GeneratedSecrets["encryption_password"] = value
	}
	_ = policy
	return nil
}

func prepareRouteTransport(kind string, raw, previous json.RawMessage, policy TransportPolicy) (json.RawMessage, error) {
	obj := map[string]any{}
	if len(bytes.TrimSpace(raw)) > 0 && !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		if err := json.Unmarshal(raw, &obj); err != nil {
			return nil, invalidf("transport %q: invalid JSON: %v", kind, err)
		}
	}
	prev := map[string]any{}
	if len(bytes.TrimSpace(previous)) > 0 {
		_ = json.Unmarshal(previous, &prev)
	}
	normalizeDomainField(kind, obj)
	for _, spec := range policy.SecretsFor(kind) {
		if spec.Key == "" {
			continue
		}
		value := firstStringValue(obj, append([]string{spec.Key}, spec.Aliases...)...)
		if value == "" {
			value = firstStringValue(prev, append([]string{spec.Key}, spec.Aliases...)...)
		}
		if value == "" {
			generated, err := generateSecret(spec.Generator)
			if err != nil {
				return nil, err
			}
			value = generated
		}
		obj[spec.Key] = value
		for _, alias := range spec.Aliases {
			alias = strings.TrimSpace(alias)
			if alias != "" {
				obj[alias] = value
			}
		}
	}
	if decoyKey := decoyRepoKey(kind); decoyKey != "" {
		if decoyRaw, ok := obj[decoyKey]; ok {
			decoy, _ := decoyRaw.(string)
			if strings.TrimSpace(decoy) != "" {
				if !policy.AllowsDecoy(kind) {
					return nil, invalidf("decoy repo URL is not supported for transport %q", kind)
				}
				normalized, err := normalizeDecoyRepoURL(kind, decoy, policy)
				if err != nil {
					return nil, err
				}
				obj[decoyKey] = normalized
			}
		}
	} else if decoyRaw, ok := obj["decoy_repo_url"]; ok {

		decoy, _ := decoyRaw.(string)
		if strings.TrimSpace(decoy) != "" && !policy.AllowsDecoy(kind) {
			return nil, invalidf("decoy repo URL is not supported for transport %q", kind)
		}
	}
	if len(obj) == 0 {
		return raw, nil
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}
	if descriptor, ok := app.DescriptorFor(kind); ok && descriptor.NormalizeRouteTransport != nil {
		normalized, normErr := descriptor.NormalizeRouteTransport(out)
		if normErr != nil {
			return nil, invalidf("transport %q: %v", kind, normErr)
		}
		return normalized, nil
	}
	return out, nil
}

func firstStringValue(obj map[string]any, keys ...string) string {
	for _, key := range keys {
		if key == "" {
			continue
		}
		if value, ok := obj[key].(string); ok && strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func normalizeDomainField(kind string, obj map[string]any) {
	descriptor, ok := app.DescriptorFor(kind)
	if !ok || strings.TrimSpace(descriptor.DomainField) == "" {
		return
	}
	value, ok := obj[descriptor.DomainField].(string)
	if !ok {
		return
	}
	normalized := app.NormalizeSchemeURL(value, descriptor.DefaultScheme)
	if normalized != value {
		obj[descriptor.DomainField] = normalized
	}
}

func decoyRepoKey(kind string) string {
	descriptor, ok := app.DescriptorFor(kind)
	if !ok {
		return ""
	}
	field, ok := descriptor.FieldByRole(app.RoleDecoyRepo)
	if !ok {
		return ""
	}
	return field.Key
}
