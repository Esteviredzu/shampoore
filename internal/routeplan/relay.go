package routeplan

import (
	"fmt"
	"net"
	"sort"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

type RelayInstance struct {
	RouteID      int64
	RouteName    string
	SubflowIndex int
	Kind         string
	Domain       string
	Secrets      map[string]string
	ServiceName  string
	Ports        []int
	LocalRelay   bool
}

func (i RelayInstance) SignalHostPort() int {
	descriptor, ok := app.DescriptorFor(i.Kind)
	if !ok {
		if len(i.Ports) > 0 {
			return i.Ports[0]
		}
		return 0
	}
	idx := descriptor.RelaySignalPortIndex()
	if idx < 0 || idx >= len(i.Ports) {
		return 0
	}
	return i.Ports[idx]
}

type relayCandidate struct {
	route    panelstore.Route
	subflow  panelstore.RouteSubflow
	index    int
	instance RelayInstance
}

type relayPortPinner interface {
	RelayPinnedPorts() map[int]int
}

func RelayInstances(node panelstore.Node, routes []panelstore.Route, nodes []panelstore.Node, local bool) ([]RelayInstance, error) {
	if !node.IsRelay {
		return nil, nil
	}
	routesByID := make(map[int64]panelstore.Route, len(routes))
	for _, route := range routes {
		routesByID[route.ID] = route
	}
	nodeSet := NewNodeSet(nodes)
	ordered := make([]panelstore.Route, 0, len(routes))
	for _, route := range routes {
		if route.Enabled {
			ordered = append(ordered, route)
		}
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].ID < ordered[j].ID })

	var candidates []relayCandidate
	for _, route := range ordered {
		if descriptor, ok := app.DescriptorFor(route.TransportType); ok && descriptor.Caps.Multi != nil {
			if len(route.SubRouteIDs) > 0 {

				continue
			}
			for idx, sf := range Subflows(route, routesByID) {
				if sf.RelayNodeID != node.ID {
					continue
				}
				if descriptor, ok := app.DescriptorFor(sf.Type); !ok || descriptor.Caps.Relay == nil {
					continue
				}
				candidates = append(candidates, relayCandidate{route: route, subflow: sf, index: idx})
			}
			continue
		}
		if route.RelayNodeID != node.ID {
			continue
		}
		if descriptor, ok := app.DescriptorFor(route.TransportType); !ok || descriptor.Caps.Relay == nil {
			continue
		}
		sf := panelstore.RouteSubflow{Type: route.TransportType, Transport: route.Transport, RelayNodeID: route.RelayNodeID}
		candidates = append(candidates, relayCandidate{route: route, subflow: sf})
	}

	counters := map[string]int{}
	out := make([]RelayInstance, 0, len(candidates))
	for _, candidate := range candidates {
		nodeSetCopy := nodeSet
		domain := RouteDomain(candidate.route, candidate.subflow, nodeSetCopy)
		if domain == "" {
			return nil, fmt.Errorf("routeplan: route %d (%s): transport %q has no domain", candidate.route.ID, candidate.route.Name, candidate.subflow.Type)
		}
		descriptor, _ := app.DescriptorFor(candidate.subflow.Type)
		basePort, err := relayBasePort(descriptor.RelayUpstreamAddr())
		if err != nil {
			return nil, fmt.Errorf("routeplan: transport %q: %w", candidate.subflow.Type, err)
		}
		span := descriptor.RelayPortSpan()
		start := basePort - descriptor.RelaySignalPortIndex()
		if start <= 0 {
			start = basePort
		}
		offset := counters[candidate.subflow.Type]
		counters[candidate.subflow.Type] = offset + 1
		ports := make([]int, span)
		for i := 0; i < span; i++ {
			ports[i] = start + offset*span + i
		}

		if descriptor.Caps.Relay != nil {
			if pinner, ok := descriptor.Caps.Relay.(relayPortPinner); ok {
				for slot, base := range pinner.RelayPinnedPorts() {
					if slot < 0 || slot >= span || base <= 0 {
						continue
					}
					ports[slot] = base + offset
				}
			}
		}
		service := fmt.Sprintf("relay-route-%d", candidate.route.ID)
		if candidate.route.TransportType != candidate.subflow.Type || len(candidate.route.Transports) > 0 {
			service = fmt.Sprintf("relay-route-%d-%d", candidate.route.ID, candidate.index)
		}
		instance := RelayInstance{
			RouteID:      candidate.route.ID,
			RouteName:    candidate.route.Name,
			SubflowIndex: candidate.index,
			Kind:         candidate.subflow.Type,
			Domain:       domain,
			Secrets:      RouteSecrets(candidate.route, candidate.subflow, nodeSetCopy),
			ServiceName:  service,
			Ports:        ports,
			LocalRelay:   local,
		}
		out = append(out, instance)
	}
	return out, nil
}

func relayBasePort(upstream string) (int, error) {
	_, port, err := net.SplitHostPort(upstream)
	if err != nil {
		return 0, fmt.Errorf("invalid relay upstream %q: %w", upstream, err)
	}
	var value int
	if _, err := fmt.Sscanf(port, "%d", &value); err != nil || value <= 0 || value > 65535 {
		return 0, fmt.Errorf("invalid relay upstream %q", upstream)
	}
	return value, nil
}
