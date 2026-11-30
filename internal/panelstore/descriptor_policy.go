package panelstore

import (
	"encoding/json"
	"sort"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/capability"
)

func BaseSecretSpecs() []capability.SecretSpec {
	return []capability.SecretSpec{
		{
			Key:       "encryption_password",
			Label:     "Encryption Password",
			Generator: capability.SecretGenerator{Kind: "hex", Bytes: 32},
			Editable:  true,
		},
		{
			Key:       "tunnel_id",
			Label:     "Tunnel ID",
			Generator: capability.SecretGenerator{Kind: "literal", Prefix: "shampoore"},
			Editable:  false,
		},
	}
}

type DescriptorPolicy struct{}

func (DescriptorPolicy) Known(kind string) bool {
	_, ok := app.DescriptorFor(kind)
	return ok
}

func (DescriptorPolicy) IsMulti(kind string) bool {
	d, ok := app.DescriptorFor(kind)
	return ok && d.Caps.Multi != nil
}

func (DescriptorPolicy) MultiKinds() []string {
	var out []string
	for _, d := range app.AllDescriptors() {
		if d.Caps.Multi != nil {
			out = append(out, d.Kind)
		}
	}
	sort.Strings(out)
	return out
}

func (DescriptorPolicy) MultiStrategies(kind string) []string {
	d, ok := app.DescriptorFor(kind)
	if !ok || d.Caps.Multi == nil {
		return nil
	}
	strategies := d.Caps.Multi.Strategies()
	out := make([]string, 0, len(strategies))
	for _, strategy := range strategies {
		if strategy.ID != "" {
			out = append(out, strategy.ID)
		}
	}
	return out
}

func (DescriptorPolicy) AllowsDecoy(kind string) bool {
	d, ok := app.DescriptorFor(kind)
	return ok && d.SupportsDecoy()
}

func (DescriptorPolicy) SupportsRelay(kind string) bool {
	d, ok := app.DescriptorFor(kind)
	return ok && d.Caps.Relay != nil
}

func (DescriptorPolicy) ValidateTransport(kind string, raw json.RawMessage) error {
	d, ok := app.DescriptorFor(kind)
	if !ok || d.Validate == nil {
		return nil
	}
	return d.Validate(raw)
}

func (DescriptorPolicy) Secrets() []capability.SecretSpec {
	specs := BaseSecretSpecs()
	seen := make(map[string]struct{}, len(specs))
	for _, spec := range specs {
		seen[spec.Key] = struct{}{}
	}
	for _, d := range app.AllDescriptors() {
		if d.Caps.Secrets == nil {
			continue
		}
		for _, spec := range d.Caps.Secrets.SecretSpecs() {
			if spec.Key == "" {
				continue
			}
			if _, ok := seen[spec.Key]; ok {
				continue
			}
			seen[spec.Key] = struct{}{}
			specs = append(specs, spec)
		}
	}
	return specs
}

func (DescriptorPolicy) SecretsFor(kind string) []capability.SecretSpec {
	d, ok := app.DescriptorFor(kind)
	if !ok || d.Caps.Secrets == nil {
		return nil
	}
	specs := d.Caps.Secrets.SecretSpecs()
	out := make([]capability.SecretSpec, 0, len(specs))
	for _, spec := range specs {
		if spec.Key != "" {
			out = append(out, spec)
		}
	}
	return out
}

func (p DescriptorPolicy) EditableSecret(key string) bool {
	for _, spec := range p.Secrets() {
		if spec.Key == key {
			return spec.Editable
		}
	}
	return false
}
