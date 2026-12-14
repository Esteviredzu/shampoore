package livekit_datachannel

import (
	"context"
	"net"
	"net/url"
	"strings"

	"golang.org/x/net/proxy"

	"github.com/Esteviredzu/shampoore/internal/netdial"
)

const turnTLSPort = "5349"

type turnPortDialer struct {
	base proxy.Dialer

	host string

	port string
}

func newTURNRewriteDialer(signalURL string, base proxy.Dialer) proxy.Dialer {
	if base == nil {
		base = netdial.NewProtectedDialer()
	}
	return &turnPortDialer{
		base: base,
		host: signalingHost(signalURL),
		port: turnTLSPort,
	}
}

func signalingHost(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if !strings.Contains(raw, "://") {
		raw = "wss://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return strings.ToLower(u.Hostname())
}

func (d *turnPortDialer) normalizeTURNAttempt(network, addr string) (string, string) {

	switch strings.ToLower(strings.TrimSpace(network)) {
	case "tcp", "tcp6", "tcp4":
		network = "tcp4"
	}

	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" || port == "" {
		return network, addr
	}

	if d.host == "" || strings.ToLower(strings.Trim(host, "[]")) != d.host {
		return network, addr
	}

	if port != "443" {
		return network, addr
	}
	target := d.port
	if target == "" {
		target = turnTLSPort
	}
	return network, net.JoinHostPort(host, target)
}

func (d *turnPortDialer) Dial(network, addr string) (net.Conn, error) {
	return d.DialContext(context.Background(), network, addr)
}

func (d *turnPortDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	network, addr = d.normalizeTURNAttempt(network, addr)
	if c, ok := d.base.(interface {
		DialContext(context.Context, string, string) (net.Conn, error)
	}); ok {
		return c.DialContext(ctx, network, addr)
	}
	return d.base.Dial(network, addr)
}

var _ proxy.Dialer = (*turnPortDialer)(nil)
var _ proxy.ContextDialer = (*turnPortDialer)(nil)
