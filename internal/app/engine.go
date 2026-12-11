package app

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
)

type EngineDescriptor struct {
	Kind        string
	DisplayName string
	Description string
}

var (
	enginesMu sync.RWMutex
	engines   = map[string]EngineDescriptor{}
)

func RegisterEngine(e EngineDescriptor) error {
	e.Kind = strings.TrimSpace(e.Kind)
	if e.Kind == "" {
		return errors.New("app: engine kind is empty")
	}
	if strings.TrimSpace(e.DisplayName) == "" {
		e.DisplayName = e.Kind
	}

	enginesMu.Lock()
	defer enginesMu.Unlock()
	if existing, ok := engines[e.Kind]; ok {
		if existing.DisplayName == e.DisplayName && existing.Description == e.Description {
			return nil
		}
		return fmt.Errorf("app: engine %q already registered as %+v", e.Kind, existing)
	}
	engines[e.Kind] = e
	return nil
}

func EngineFor(kind string) (EngineDescriptor, bool) {
	kind = strings.TrimSpace(kind)
	enginesMu.RLock()
	defer enginesMu.RUnlock()
	e, ok := engines[kind]
	return e, ok
}

func AllEngines() []EngineDescriptor {
	enginesMu.RLock()
	defer enginesMu.RUnlock()
	out := make([]EngineDescriptor, 0, len(engines))
	for _, e := range engines {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Kind < out[j].Kind })
	return out
}

func EngineName(kind string) string {
	if e, ok := EngineFor(kind); ok && e.DisplayName != "" {
		return e.DisplayName
	}
	return strings.TrimSpace(kind)
}

func (d Descriptor) EngineInfo() (EngineDescriptor, bool) {
	if strings.TrimSpace(d.Engine) == "" {
		return EngineDescriptor{}, false
	}
	return EngineFor(d.Engine)
}

func EngineLabel(kind string) string {
	d, ok := DescriptorFor(kind)
	if !ok || strings.TrimSpace(d.Engine) == "" {
		return ""
	}
	return EngineName(d.Engine)
}

func DescriptorEngine(kind string) string {
	d, ok := DescriptorFor(kind)
	if !ok {
		return ""
	}
	return strings.TrimSpace(d.Engine)
}

func TransportLabel(kind string) string {
	if d, ok := DescriptorFor(kind); ok && strings.TrimSpace(d.DisplayName) != "" {
		return d.DisplayName
	}
	return strings.TrimSpace(kind)
}
