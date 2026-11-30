package manager

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

const managerSaaSTestKind = "manager_saas_test"

func init() {
	err := app.RegisterDescriptor(app.Descriptor{
		Kind: managerSaaSTestKind,
		Caps: app.Capabilities{
			Server:    app.ServerConfigAdapter{ExitFn: managerSaaSServerConfig, SubflowFn: managerSaaSServerConfig},
			Multiuser: app.MultiuserConfig{},
		},
		Build: managerSaaSBuild,
	})
	if err != nil {
		panic(err)
	}
}

func managerSaaSServerConfig(p app.RouteParams) (app.Settings, error) {
	return app.Settings{
		Name:               p.RouteName,
		Type:               managerSaaSTestKind,
		Transport:          []byte(`{"key":"x","multiuser":true,"users":[]}`),
		ExitNodeID:         p.ExitNodeID,
		EncryptionPassword: p.EncryptionPassword,
	}, nil
}

func managerSaaSBuild(ctx context.Context, s *app.Settings, role string, logger logging.ContextLogger, _ app.Values) (*app.BuildResult, error) {
	tr := &managerBlockingTransport{ctx: ctx}
	specs := app.UsersFromTransport(s.TransportData())
	registry := auth.NewRegistry()
	if err := registry.Replace(specs); err != nil {
		return nil, err
	}
	srv := app.NewSingleSessionServer(tr, logger, tunnel.Config{
		FlushInterval: 5 * time.Millisecond,
		Registry:      registry,
	}, registry, nil)
	return &app.BuildResult{SessionServer: srv, UserRegistry: registry}, nil
}

type managerBlockingTransport struct {
	ctx context.Context
}

func (t *managerBlockingTransport) Start(context.Context) error { return nil }
func (t *managerBlockingTransport) Stop(context.Context) error  { return nil }
func (t *managerBlockingTransport) Send(context.Context, []byte) error {
	return nil
}
func (t *managerBlockingTransport) Receive(ctx context.Context) ([]byte, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
func (t *managerBlockingTransport) MaxMessageSize() int   { return 1 << 20 }
func (t *managerBlockingTransport) BytesDelivered() int64 { return 0 }
func (t *managerBlockingTransport) BytesAcked() int64     { return 0 }

var _ transport.Transport = (*managerBlockingTransport)(nil)

func TestManagerLoadStartsEnabledSaaSConfig(t *testing.T) {
	dir := t.TempDir()
	config := `{"name":"route-7","type":"` + managerSaaSTestKind + `","exit_node_id":"2","transport":{"key":"x"},"enabled":true}`
	if err := os.WriteFile(filepath.Join(dir, "route-7.json"), []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mgr := New(dir, logging.New("manager-test", false), nil, false)
	if err := mgr.Load(ctx); err != nil {
		t.Fatalf("load: %v", err)
	}
	defer mgr.Close()
	deadline := time.Now().Add(3 * time.Second)
	for {
		entry, ok := mgr.Get("route-7")
		if ok && entry.Status == StatusRunning {
			return
		}
		if ok && entry.Status == StatusError {
			t.Fatalf("config failed to start: %+v", entry)
		}
		if time.Now().After(deadline) {
			t.Fatalf("config did not start: %+v", entry)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
