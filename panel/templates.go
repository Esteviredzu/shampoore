package panel

import (
	"encoding/json"
	"sort"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/capability"
)

type TemplateCapabilities struct {
	Deployable    bool                    `json:"deployable"`
	DefaultRelay  bool                    `json:"default_relay,omitempty"`
	ClientConfig  bool                    `json:"client_config"`
	ServerConfig  bool                    `json:"server_config"`
	Multiuser     bool                    `json:"multiuser"`
	Decoy         bool                    `json:"decoy"`
	SupportsRelay bool                    `json:"supports_relay"`
	Multi         bool                    `json:"multi"`
	Strategies    []app.MultiStrategy     `json:"strategies,omitempty"`
	Secrets       []capability.SecretSpec `json:"secrets,omitempty"`
}

type Template struct {
	ID            string               `json:"id"`
	DisplayName   string               `json:"display_name"`
	Description   string               `json:"description"`
	Kind          string               `json:"kind"`
	Engine        string               `json:"engine,omitempty"`
	EngineDisplay string               `json:"engine_display_name,omitempty"`
	Example       string               `json:"example"`
	Fields        []app.Field          `json:"fields,omitempty"`
	DomainField   string               `json:"domain_field,omitempty"`
	DefaultScheme string               `json:"default_scheme,omitempty"`
	Capabilities  TemplateCapabilities `json:"capabilities"`
}

type TemplateCatalog struct {
	Templates []Template `json:"templates"`
	MultiKind string     `json:"multi_kind"`
}

func LoadTemplates() []Template {
	out := make([]Template, 0)
	for _, d := range app.AllDescriptors() {
		ex := buildExample(d)
		engine := strings.TrimSpace(d.Engine)
		out = append(out, Template{
			ID:            d.Kind,
			DisplayName:   d.DisplayName,
			Description:   d.Description,
			Kind:          d.Kind,
			Engine:        engine,
			EngineDisplay: app.EngineName(engine),
			Example:       ex,
			Fields:        publicFields(d.Fields),
			DomainField:   d.DomainField,
			DefaultScheme: d.DefaultScheme,
			Capabilities:  templateCapabilities(d),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func LoadTemplateCatalog() TemplateCatalog {
	return TemplateCatalog{
		Templates: LoadTemplates(),
		MultiKind: app.PrimaryMultiKind(),
	}
}

func publicFields(fields []app.Field) []app.Field {
	out := make([]app.Field, 0, len(fields))
	for _, f := range fields {
		if f.Internal {
			continue
		}
		out = append(out, f)
	}
	return out
}

func templateCapabilities(d app.Descriptor) TemplateCapabilities {
	caps := TemplateCapabilities{
		Deployable:    d.Caps.Relay != nil,
		DefaultRelay:  d.DefaultRelay,
		ClientConfig:  d.Caps.Client != nil,
		ServerConfig:  d.Caps.Server != nil,
		Multiuser:     d.Caps.Multiuser != nil,
		Decoy:         d.SupportsDecoy(),
		SupportsRelay: d.Caps.Relay != nil,
		Multi:         d.Caps.Multi != nil,
	}
	if d.Caps.Multi != nil {
		caps.Strategies = d.Caps.Multi.Strategies()
	}
	if d.Caps.Secrets != nil {
		caps.Secrets = d.Caps.Secrets.SecretSpecs()
	}
	return caps
}

func buildExample(d app.Descriptor) string {
	root := map[string]interface{}{
		"type": d.Kind,
	}

	if d.Caps.Multi != nil {
		strategy := ""
		if strategies := d.Caps.Multi.Strategies(); len(strategies) > 0 {
			strategy = strategies[0].ID
		}
		root["transport"] = map[string]interface{}{
			"strategy":   strategy,
			"transports": []interface{}{},
		}
	} else {
		tr := make(map[string]interface{})
		for _, f := range publicFields(d.Fields) {
			var val interface{}
			switch f.Type {
			case app.FieldTypeText:
				val = f.Placeholder
				if val == "" {
					val = "value"
				}
			case app.FieldTypePassword:
				val = "secret"
			case app.FieldTypeNumber:
				val = 0
			case app.FieldTypeBool:
				val = false
			}
			tr[f.Key] = val
		}
		root["transport"] = tr
	}

	b, _ := json.MarshalIndent(root, "", "  ")
	return string(b)
}
