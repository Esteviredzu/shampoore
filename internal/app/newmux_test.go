package app

import (
	"context"
	"io"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
)

type newMuxFake struct{ started bool }

func (m *newMuxFake) Start(context.Context) error { m.started = true; return nil }
func (m *newMuxFake) Stop(context.Context) error  { return nil }
func (m *newMuxFake) OpenStream(context.Context, map[string]any) (multiplexing.Stream, error) {
	return nil, io.EOF
}
func (m *newMuxFake) AcceptStream(context.Context) (multiplexing.Stream, error) {
	return nil, io.EOF
}

func TestBuildClientKeepsMultiMuxRebuildable(t *testing.T) {
	const kind = "test_newmux_transport"
	rebuilt := &newMuxFake{}
	if err := RegisterDescriptor(Descriptor{
		Kind: kind,
		Build: func(context.Context, *Settings, string, logging.ContextLogger, Values) (*BuildResult, error) {
			return &BuildResult{
				StreamMux: &newMuxFake{},
				NewMux:    func() multiplexing.StreamMultiplexer { return rebuilt },
			}, nil
		},
	}); err != nil {
		t.Fatalf("register: %v", err)
	}

	rt, mux, err := BuildClient(context.Background(), &Settings{Type: kind}, nil)
	if err != nil {
		t.Fatalf("BuildClient: %v", err)
	}
	if mux == nil || rt.StreamMux != mux {
		t.Fatal("BuildClient did not return the supplied multiplexer")
	}
	if rt.NewMux == nil {
		t.Fatal("Runtime.NewMux is nil for a multi-style transport")
	}
	if got := rt.NewMux(); got != rebuilt {
		t.Fatalf("NewMux returned %T, want the rebuilt multiplexer", got)
	}
}
