package app

import (
	"errors"
	"fmt"
	"strings"
	"sync"
)

var ErrNoBuilder = errors.New("app: transport builder is not linked into this binary")

const (
	RoleClient = "client"

	RoleServer = "server"
)

type builderKey struct {
	kind string
	role string
}

var (
	buildersMu sync.RWMutex
	builders   = map[builderKey]Builder{}
)

func normalizeRole(role string) string {
	role = strings.TrimSpace(role)
	if role == RoleServer {
		return RoleServer
	}
	return RoleClient
}

func RegisterBuilder(kind, role string, fn Builder) error {
	kind = strings.TrimSpace(kind)
	if kind == "" {
		return errors.New("app: builder kind is required")
	}
	if fn == nil {
		return fmt.Errorf("app: builder for %q (%s) is nil", kind, role)
	}
	key := builderKey{kind: kind, role: normalizeRole(role)}
	buildersMu.Lock()
	defer buildersMu.Unlock()
	if _, exists := builders[key]; exists {
		return fmt.Errorf("app: builder for %q (%s) is already registered", key.kind, key.role)
	}
	builders[key] = fn
	return nil
}

func MustRegisterBuilder(kind, role string, fn Builder) {
	if err := RegisterBuilder(kind, role, fn); err != nil {
		panic(err)
	}
}

func BuilderFor(kind, role string) (Builder, bool) {
	kind = strings.TrimSpace(kind)
	if kind == "" {
		return nil, false
	}
	buildersMu.RLock()
	defer buildersMu.RUnlock()
	fn, ok := builders[builderKey{kind: kind, role: normalizeRole(role)}]
	return fn, ok
}

func HasBuilder(kind, role string) bool {
	_, ok := BuilderFor(kind, role)
	return ok
}

func (d Descriptor) Builder(role string) (Builder, error) {
	if d.Build != nil {
		return d.Build, nil
	}
	if fn, ok := BuilderFor(d.Kind, role); ok && fn != nil {
		return fn, nil
	}
	return nil, fmt.Errorf("app: transport %q (%s): %w", d.Kind, normalizeRole(role), ErrNoBuilder)
}
