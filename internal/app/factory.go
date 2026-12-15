package app

import (
	"context"
	"fmt"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/retry"
)

func BuildRuntime(
	ctx context.Context,
	s *Settings,
	role string,
	logger logging.ContextLogger,
) (*Runtime, error) {
	d, ok := DescriptorFor(s.TransportKind())
	if !ok {
		return nil, fmt.Errorf("app: unknown transport %q", s.TransportKind())
	}

	if role == "client" {
		userID := strings.TrimSpace(s.UserID)
		if userID == "" {
			userID = TransportUserIDForKind(s.TransportKind(), s.Transport)
		}
		if userID != "" && strings.TrimSpace(s.EncryptionPassword) == "" {
			return nil, fmt.Errorf("app: client identity %q requires encryption_password (SecurePipe would be skipped)", userID)
		}
	}
	if role == "server" && d.Caps.Multiuser != nil &&
		TransportMultiuserForKind(s.TransportKind(), s.Transport) && strings.TrimSpace(s.EncryptionPassword) == "" {
		return nil, fmt.Errorf("app: multiuser transport %q requires encryption_password", s.Type)
	}

	eff := d.Defaults.Merge(s.Advanced)

	builder, err := d.Builder(role)
	if err != nil {
		return nil, err
	}

	gate := retry.New()
	ctx = retry.WithGate(ctx, gate)
	res, err := builder(ctx, s, role, logger, eff)
	if err != nil {
		return nil, err
	}

	rt := NewRuntime(res.Transport, res.Provider, res.BypassHosts, res.Side)
	rt.RetryGate = gate
	rt.StreamMux = res.StreamMux
	rt.NewMux = res.NewMux
	rt.ConnectedIPs = res.ConnectedIPs
	rt.UserRegistry = res.UserRegistry
	rt.UserRegistries = res.UserRegistries
	rt.SessionServer = res.SessionServer
	rt.MuxConfig = MuxConfig{
		FlushMs:        eff.Int("mux_flush_ms", 20),
		FlushJitterMs:  eff.Int("mux_flush_jitter_ms", 10),
		FlushThreshold: eff.Int("mux_flush_threshold", 12000),
		UserID:         s.UserID,
		ExitNodeID:     s.ExitNodeID,
	}
	return rt, nil
}
