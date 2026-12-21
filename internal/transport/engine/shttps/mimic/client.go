package mimic

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/transport"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/httpstream"
)

type Client struct {
	*httpstream.Client
	kind   string
	engine string
}

func NewClient(kind, engine string, profile httpstream.MimicProfile, cfg Config, exitNodeID string, httpClient *http.Client, logger logging.ContextLogger) (*Client, error) {
	return NewClientWithSession(kind, engine, profile, cfg, exitNodeID, httpClient, logger, nil)
}

func NewClientWithSession(
	kind, engine string,
	profile httpstream.MimicProfile,
	cfg Config,
	exitNodeID string,
	httpClient *http.Client,
	logger logging.ContextLogger,
	session *stealth.Session,
) (*Client, error) {
	cfg = cfg.WithDefaults()
	if strings.TrimSpace(cfg.URL) == "" {
		return nil, fmt.Errorf("%s: url is required", kind)
	}
	engineCfg := httpstream.ClientConfig{
		BaseURL:           cfg.URL,
		Secret:            cfg.Secret,
		Namespace:         cfg.Namespace,
		UserID:            cfg.UserID,
		ExitNodeID:        strings.TrimSpace(exitNodeID),
		Role:              cfg.Role,
		HTTPClient:        httpClient,
		Logger:            logger,
		Stealth:           session,
		AllowInsecureHTTP: cfg.AllowInsecureHTTP,
	}
	engineClient, err := httpstream.NewClient(profile, engineCfg)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", kind, err)
	}
	return &Client{Client: engineClient, kind: kind, engine: engine}, nil
}

func (c *Client) WalkLayers() []transport.Layer {
	if c == nil || c.Client == nil {
		return nil
	}
	return RenameLayers(c.Client.WalkLayers(), c.kind, c.engine)
}

type NotifyTransport struct {
	transport.Transport
	notify func()
}

func (t NotifyTransport) NotifyNetworkChanged() {
	if t.notify != nil {
		t.notify()
	}
}

func (t NotifyTransport) WalkLayers() []transport.Layer {
	if tel, ok := t.Transport.(transport.Telemetry); ok {
		return tel.WalkLayers()
	}
	return nil
}

func (t NotifyTransport) ResetPools() {
	transport.ResetPools(t.Transport)
}

func RenameLayers(layers []transport.Layer, kind, engine string) []transport.Layer {
	for i := range layers {
		layers[i].Type = kind
		layers[i].Engine = engine
	}
	return layers
}

var _ transport.Transport = (*Client)(nil)
var _ transport.Telemetry = (*Client)(nil)
var _ transport.Transport = NotifyTransport{}
