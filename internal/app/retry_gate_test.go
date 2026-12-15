package app

import (
	"context"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/retry"
)

const retryGateProbeKind = "retry_gate_probe"

func registerRetryGateProbe(t *testing.T, seen chan<- *retry.Gate) {
	t.Helper()
	t.Cleanup(func() {
		buildersMu.Lock()
		delete(builders, builderKey{kind: retryGateProbeKind, role: RoleClient})
		buildersMu.Unlock()
	})
	if _, ok := DescriptorFor(retryGateProbeKind); !ok {
		if err := RegisterDescriptor(Descriptor{
			Kind:        retryGateProbeKind,
			DisplayName: "Retry Gate Probe",
		}); err != nil {
			t.Fatalf("register descriptor: %v", err)
		}
	}
	if err := RegisterBuilder(retryGateProbeKind, RoleClient, func(
		ctx context.Context,
		s *Settings,
		role string,
		logger logging.ContextLogger,
		eff Values,
	) (*BuildResult, error) {
		seen <- retry.FromContext(ctx)
		return &BuildResult{Transport: &idleBindTransport{}}, nil
	}); err != nil {
		t.Fatalf("register builder: %v", err)
	}
}

func TestBuildRuntimeAttachesOneRetryGatePerRuntime(t *testing.T) {
	seen := make(chan *retry.Gate, 1)
	registerRetryGateProbe(t, seen)

	settings := &Settings{Type: retryGateProbeKind}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rt, err := BuildRuntime(ctx, settings, RoleClient, nil)
	if err != nil {
		t.Fatalf("BuildRuntime: %v", err)
	}
	if rt.RetryGate == nil {
		t.Fatal("runtime has no retry gate")
	}
	select {
	case got := <-seen:
		if got == nil {
			t.Fatal("builder did not receive the gate through the context")
		}
		if got != rt.RetryGate {
			t.Fatal("builder saw a different gate than the runtime exposes")
		}
	default:
		t.Fatal("builder was never called")
	}

	if rt.RetryGate.Engaged() {
		t.Fatal("a fresh runtime must start with an inert gate: a cold start has to stay parallel")
	}

	rt.RetryGate.Engage()
	other, err := BuildRuntime(ctx, settings, RoleClient, nil)
	if err != nil {
		t.Fatalf("second BuildRuntime: %v", err)
	}
	if other.RetryGate == rt.RetryGate {
		t.Fatal("two runtimes share one retry gate")
	}
	if other.RetryGate.Engaged() {
		t.Fatal("a new runtime inherited the engaged state of another session")
	}
}
