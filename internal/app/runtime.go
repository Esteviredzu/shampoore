package app

import (
	"context"
	"errors"
	"sync"

	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
	"github.com/Esteviredzu/shampoore/internal/retry"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type SideService interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

type Runtime struct {
	Transport    transport.Transport
	StreamMux    multiplexing.StreamMultiplexer
	NewMux       func() multiplexing.StreamMultiplexer
	Provider     Provider
	BypassHosts  []string
	ConnectedIPs func() []string
	MuxConfig    MuxConfig
	sideServices []SideService

	UserRegistry *auth.UserRegistry

	UserRegistries []*auth.UserRegistry

	SessionServer SessionServer

	Idle *idle.Controller

	RetryGate *retry.Gate

	mu      sync.Mutex
	started bool

	idleMu     sync.Mutex
	idleLayers idleLayerSource
	idleMux    any
	idleStop   context.CancelFunc
	idleDone   chan struct{}
}

func NewRuntime(
	t transport.Transport,
	provider Provider,
	bypass []string,
	side []SideService,
) *Runtime {
	return &Runtime{
		Transport:    t,
		Provider:     provider,
		BypassHosts:  bypass,
		sideServices: side,
		Idle:         idle.New(),
	}
}

func (r *Runtime) Registries() []*auth.UserRegistry {
	if r == nil {
		return nil
	}
	out := make([]*auth.UserRegistry, 0, len(r.UserRegistries)+1)
	seen := make(map[*auth.UserRegistry]struct{}, len(r.UserRegistries)+1)
	add := func(reg *auth.UserRegistry) {
		if reg == nil {
			return
		}
		if _, ok := seen[reg]; ok {
			return
		}
		seen[reg] = struct{}{}
		out = append(out, reg)
	}
	add(r.UserRegistry)
	for _, reg := range r.UserRegistries {
		add(reg)
	}
	return out
}

func (r *Runtime) Start(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.started {
		return nil
	}
	for i, svc := range r.sideServices {
		if err := svc.Start(ctx); err != nil {
			var cleanup []error
			for j := i - 1; j >= 0; j-- {
				if stopErr := r.sideServices[j].Stop(ctx); stopErr != nil {
					cleanup = append(cleanup, stopErr)
				}
			}
			if r.Provider != nil {
				if stopErr := r.Provider.Stop(ctx); stopErr != nil {
					cleanup = append(cleanup, stopErr)
				}
			}
			return errors.Join(append([]error{err}, cleanup...)...)
		}
	}
	r.started = true
	r.bindIdleController()
	r.SetIdleSampling(ctx)
	return nil
}

func (r *Runtime) bindIdleController() {
	if r == nil || r.Idle == nil || r.Transport == nil {
		return
	}
	if b, ok := r.Transport.(interface{ SetIdleController(*idle.Controller) }); ok {
		b.SetIdleController(r.Idle)
	}
}

func (r *Runtime) Stop(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	started := r.started
	r.started = false
	r.StopIdleSampling()
	if r.RetryGate != nil {
		r.RetryGate.Disengage()
	}

	idle.Uninstall(r.Idle)

	var errs []error
	if started {
		for i := len(r.sideServices) - 1; i >= 0; i-- {
			if err := r.sideServices[i].Stop(ctx); err != nil {
				errs = append(errs, err)
			}
		}
	}

	if r.Provider != nil {
		if err := r.Provider.Stop(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (r *Runtime) NotifyNetworkChanged() {
	if r == nil {
		return
	}

	transport.ResetPools(r.Transport)

	utlsdial.ResetEndpointBreaker()

	r.RetryGate.Poke()
	if n, ok := r.Provider.(interface{ NotifyNetworkChanged() }); ok {
		n.NotifyNetworkChanged()
	}
	if n, ok := r.StreamMux.(interface{ NotifyNetworkChanged() }); ok {
		n.NotifyNetworkChanged()
	}
	if n, ok := r.Transport.(interface{ NotifyNetworkChanged() }); ok {
		n.NotifyNetworkChanged()
	}
}
