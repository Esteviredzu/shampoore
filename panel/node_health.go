package panel

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

func (a *API) StartNodeHealthMonitor(ctx context.Context) {
	if a == nil || a.store == nil {
		return
	}
	every := a.nodeHealthEvery
	if every <= 0 {
		every = 5 * time.Second
	}
	go func() {

		a.sweepNodeHealth(ctx)
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				a.sweepNodeHealth(ctx)
			}
		}
	}()
}

func (a *API) sweepNodeHealth(ctx context.Context) {
	if a == nil || a.store == nil {
		return
	}
	nodes, err := a.store.ListNode(ctx)
	if err != nil {
		if ctx.Err() == nil && a.logger != nil {
			a.logger.Warn("panel: list nodes for health check: ", err)
		}
		return
	}
	window := a.nodeOnlineWindow
	if window <= 0 {
		window = panelstore.NodeOnlineWindow
	}
	now := time.Now()
	for _, node := range nodes {
		if ctx.Err() != nil {
			return
		}
		if node.LastSeen.IsZero() || now.Sub(node.LastSeen) <= window {
			continue
		}
		switch node.Status {
		case panelstore.NodeStatusOnline, panelstore.NodeStatusDeployed:
		default:
			continue
		}
		reason := fmt.Sprintf("node is offline: no agent heartbeat since %s",
			node.LastSeen.UTC().Format(time.RFC3339))
		if probeErr := a.probeNode(ctx, node); probeErr != nil {
			reason += "; " + probeErr.Error()
		} else {
			reason += "; host is reachable but the agent is not reporting"
		}
		statusCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := a.store.MarkNodeOfflineIfStale(statusCtx, node.ID, node.LastSeen, reason)
		cancel()
		if err != nil && a.logger != nil {
			a.logger.Warn("panel: mark node "+node.Name+" offline: ", err)
		}
	}
}

func (a *API) probeNode(ctx context.Context, node panelstore.Node) error {
	if a != nil && a.nodeProbe != nil {
		return a.nodeProbe(ctx, node)
	}
	timeout := 4 * time.Second
	if a != nil && a.nodeProbeTimeout > 0 {
		timeout = a.nodeProbeTimeout
	}
	return probeNodeTCP(ctx, node, timeout)
}

func probeNodeTCP(ctx context.Context, node panelstore.Node, timeout time.Duration) error {
	host := strings.TrimSpace(node.SSHHost)
	if host == "" {
		return errors.New("ssh_host is not configured")
	}
	port := node.SSHPort
	if port <= 0 || port > 65535 {
		port = 22
	}
	if timeout <= 0 {
		timeout = 4 * time.Second
	}
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	dialer := net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(dialCtx, "tcp", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		return fmt.Errorf("tcp %s:%d: %w", host, port, err)
	}
	return conn.Close()
}
