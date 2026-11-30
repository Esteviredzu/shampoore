package panel

import (
	"context"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/provisioner"
)

type Option func(*API)

type NodeDeployer interface {
	DeployNode(ctx context.Context, node panelstore.Node) (*provisioner.DeployResult, error)
	CleanupNode(ctx context.Context, node panelstore.Node) (*provisioner.CleanupResult, error)
	SetNodeRunning(ctx context.Context, node panelstore.Node, running bool) (*provisioner.ServiceResult, error)
}

func WithStore(store *panelstore.Store) Option {
	return func(a *API) { a.store = store }
}

func WithProvisioner(p NodeDeployer) Option {
	return func(a *API) { a.provisioner = p }
}

func WithPublicURL(url string) Option {
	return func(a *API) { a.publicURL = strings.TrimSpace(url) }
}

func WithPublicListen(addr string) Option {
	return func(a *API) { a.publicListen = strings.TrimSpace(addr) }
}

func WithCaddy(c CaddySyncer) Option {
	return func(a *API) { a.caddy = c }
}

func WithLocalHosts(hosts []string) Option {
	return func(a *API) { a.localHosts = append([]string(nil), hosts...) }
}

func WithPanelVersion(version string) Option {
	return func(a *API) {
		trimmed := strings.TrimSpace(version)
		if trimmed == "" {
			return
		}
		a.version = trimmed
		a.updateCfg.CurrentVersion = trimmed
	}
}

func WithUpdateRepo(repo string) Option {
	return func(a *API) { a.updateCfg.Repo = strings.TrimSpace(repo) }
}

func WithUpdateToken(token string) Option {
	return func(a *API) { a.updateCfg.Token = strings.TrimSpace(token) }
}

func WithUpdateAPIBaseURL(baseURL string) Option {
	return func(a *API) { a.updateCfg.APIBaseURL = strings.TrimSpace(baseURL) }
}

func WithUpdateBinaryDir(dir string) Option {
	return func(a *API) { a.updateCfg.BinaryDir = strings.TrimSpace(dir) }
}
