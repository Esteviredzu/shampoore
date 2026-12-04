package routeplan

import (
	"encoding/json"
	"fmt"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

type NodeSet map[int64]panelstore.Node

type Identity struct {
	UserID             string
	EncryptionPassword string
}

func NewNodeSet(nodes []panelstore.Node) NodeSet {
	out := make(NodeSet, len(nodes))
	for _, node := range nodes {
		out[node.ID] = node
	}
	return out
}

func NewNodeSetFromMap(nodes map[int64]panelstore.Node) NodeSet {
	out := make(NodeSet, len(nodes))
	for id, node := range nodes {
		out[id] = node
	}
	return out
}

func Subflows(route panelstore.Route, routesByID map[int64]panelstore.Route) []panelstore.RouteSubflow {
	if len(route.SubRouteIDs) > 0 {
		out := make([]panelstore.RouteSubflow, 0, len(route.SubRouteIDs))
		for _, id := range route.SubRouteIDs {
			child, ok := routesByID[id]
			if !ok || !child.Enabled {
				continue
			}
			out = append(out, panelstore.RouteSubflow{
				Type:         child.TransportType,
				Transport:    child.Transport,
				RelayNodeID:  child.RelayNodeID,
				SubRouteID:   child.ID,
				SubRouteName: child.Name,
			})
		}
		return out
	}
	if len(route.Transports) > 0 {
		out := make([]panelstore.RouteSubflow, len(route.Transports))
		copy(out, route.Transports)
		return out
	}
	return []panelstore.RouteSubflow{}
}

func AffectedNodeIDs(route panelstore.Route, routesByID map[int64]panelstore.Route) []int64 {
	seen := map[int64]struct{}{}
	add := func(id int64) {
		if id > 0 {
			seen[id] = struct{}{}
		}
	}
	add(route.ExitNodeID)
	add(route.RelayNodeID)
	for _, sf := range route.Transports {
		add(sf.RelayNodeID)
	}
	for _, id := range route.SubRouteIDs {
		if child, ok := routesByID[id]; ok {
			add(child.RelayNodeID)
		}
	}
	out := make([]int64, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func MultiParents(routes []panelstore.Route) map[int64][]panelstore.Route {
	out := make(map[int64][]panelstore.Route)
	for _, route := range routes {
		if !route.Enabled || len(route.SubRouteIDs) == 0 {
			continue
		}
		descriptor, ok := app.DescriptorFor(route.TransportType)
		if !ok || descriptor.Caps.Multi == nil {
			continue
		}
		for _, id := range route.SubRouteIDs {
			if id <= 0 || id == route.ID {
				continue
			}
			out[id] = append(out[id], route)
		}
	}
	return out
}

func StandaloneRoutes(routes []panelstore.Route) []panelstore.Route {
	out := make([]panelstore.Route, 0, len(routes))
	for _, route := range routes {
		out = append(out, route)
	}
	return out
}

func endpoint(route panelstore.Route, subflow panelstore.RouteSubflow, nodes NodeSet) (panelstore.Node, bool) {
	exit, ok := nodes[route.ExitNodeID]
	if !ok {
		return panelstore.Node{}, false
	}
	relayID := subflow.RelayNodeID
	if relayID == 0 && subflow.Type == route.TransportType && route.RelayNodeID != 0 {
		relayID = route.RelayNodeID
	}
	node := exit
	if relayID > 0 {
		relay, ok := nodes[relayID]
		if !ok {
			return panelstore.Node{}, false
		}
		node = relay
	}
	return node, true
}

func RouteDomain(route panelstore.Route, subflow panelstore.RouteSubflow, nodes NodeSet) string {
	raw := routePlain(route, subflow)
	if len(raw) == 0 {
		return ""
	}
	descriptor, ok := app.DescriptorFor(subflow.Type)
	if !ok || strings.TrimSpace(descriptor.DomainField) == "" {
		return ""
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return ""
	}
	value, _ := obj[descriptor.DomainField].(string)
	return normalizeHost(value)
}

func normalizeHost(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	if strings.HasPrefix(value, "://") {
		value = strings.TrimSpace(strings.TrimPrefix(value, "://"))
	}
	if strings.Contains(value, "://") {
		parsed, err := url.Parse(value)
		if err != nil {
			return ""
		}
		return strings.ToLower(parsed.Host)
	}
	if idx := strings.IndexAny(value, "/?#"); idx >= 0 {
		value = value[:idx]
	}
	return strings.ToLower(strings.TrimSpace(value))
}

func RouteSecrets(route panelstore.Route, subflow panelstore.RouteSubflow, nodes NodeSet) map[string]string {
	out := map[string]string{}
	node, _ := endpoint(route, subflow, nodes)
	for key, value := range node.GeneratedSecrets {
		out[key] = value
	}
	descriptor, ok := app.DescriptorFor(subflow.Type)
	if !ok || len(routePlain(route, subflow)) == 0 {
		return out
	}
	var obj map[string]any
	if err := json.Unmarshal(routePlain(route, subflow), &obj); err != nil {
		return out
	}
	lookup := func(keys ...string) string {
		for _, key := range keys {
			if value, ok := obj[key].(string); ok && strings.TrimSpace(value) != "" {
				return value
			}
		}
		return ""
	}
	if descriptor.Caps.Secrets != nil {
		for _, spec := range descriptor.Caps.Secrets.SecretSpecs() {
			if spec.Key == "" {
				continue
			}
			value := lookup(append([]string{spec.Key}, spec.Aliases...)...)
			if value == "" {
				continue
			}
			out[spec.Key] = value
			for _, alias := range spec.Aliases {
				alias = strings.TrimSpace(alias)
				if alias != "" {
					out[alias] = value
				}
			}
		}
	}
	if value := lookup("encryption_password"); value != "" {
		out["encryption_password"] = value
	}
	return out
}

func MergeTransport(base, override json.RawMessage) (json.RawMessage, error) {
	if len(override) == 0 {
		return base, nil
	}
	var overrideObj map[string]json.RawMessage
	if err := json.Unmarshal(override, &overrideObj); err != nil {
		return nil, fmt.Errorf("routeplan: decode transport override: %w", err)
	}
	if len(base) == 0 {
		return json.RawMessage(override), nil
	}
	var baseObj map[string]json.RawMessage
	if err := json.Unmarshal(base, &baseObj); err != nil {
		return nil, fmt.Errorf("routeplan: decode transport base: %w", err)
	}
	for key, value := range overrideObj {
		baseObj[key] = value
	}
	merged, err := json.Marshal(baseObj)
	if err != nil {
		return nil, err
	}
	return merged, nil
}

func routePlain(route panelstore.Route, subflow panelstore.RouteSubflow) json.RawMessage {
	if len(subflow.Transport) > 0 {
		return subflow.Transport
	}
	return route.Transport
}

func pinRouteNamespace(raw json.RawMessage, kind string, params app.RouteParams) (json.RawMessage, error) {
	if len(raw) == 0 {
		return raw, nil
	}
	descriptor, ok := app.DescriptorFor(kind)
	if !ok {
		return raw, nil
	}
	field, ok := descriptor.FieldByRole(app.RoleNamespace)
	if !ok || field.Key == "" {
		return raw, nil
	}
	namespace := strings.TrimSpace(params.Namespace())
	if namespace == "" {
		return raw, nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, fmt.Errorf("routeplan: decode transport namespace: %w", err)
	}
	encoded, err := json.Marshal(namespace)
	if err != nil {
		return nil, err
	}
	if current, ok := obj[field.Key]; ok && string(current) == string(encoded) {
		return raw, nil
	}
	obj[field.Key] = encoded
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("routeplan: encode transport namespace: %w", err)
	}
	return out, nil
}

func routePassword(node panelstore.Node) string {
	if node.GeneratedSecrets == nil {
		return ""
	}
	return node.GeneratedSecrets["encryption_password"]
}

func normalizeSettings(settings *app.Settings, route panelstore.Route, descriptor app.Descriptor, userID, password string) {
	if strings.TrimSpace(settings.Type) == "" {
		settings.Type = descriptor.Kind
	}
	if strings.TrimSpace(settings.Name) == "" {
		settings.Name = route.Name
	}
	if userID != "" {
		settings.UserID = userID
	}
	settings.ExitNodeID = strconv.FormatInt(route.ExitNodeID, 10)
	if strings.TrimSpace(password) != "" {
		settings.EncryptionPassword = password
	}
}

func subflowIdentity(route panelstore.Route, subflow panelstore.RouteSubflow) (int64, string) {
	if subflow.SubRouteID > 0 {
		name := strings.TrimSpace(subflow.SubRouteName)
		if name == "" {
			name = route.Name
		}
		return subflow.SubRouteID, name
	}
	return route.ID, route.Name
}

func ClientSettings(route panelstore.Route, subflow panelstore.RouteSubflow, nodes NodeSet, identity Identity) (app.Settings, error) {
	descriptor, ok := app.DescriptorFor(subflow.Type)
	if !ok || descriptor.Caps.Client == nil {
		return app.Settings{}, fmt.Errorf("routeplan: transport %q does not provide a client config", subflow.Type)
	}
	userID := strings.TrimSpace(identity.UserID)
	if userID == "" {
		return app.Settings{}, fmt.Errorf("routeplan: route %d: client settings require a real user identity", route.ID)
	}
	node, ok := endpoint(route, subflow, nodes)
	if !ok {
		return app.Settings{}, fmt.Errorf("routeplan: route %d: endpoint node is missing", route.ID)
	}
	subID, subName := subflowIdentity(route, subflow)
	password := strings.TrimSpace(identity.EncryptionPassword)
	if password == "" {
		password = routePassword(node)
	}
	params := app.RouteParams{
		Role:               app.RouteRoleSubscription,
		RouteID:            route.ID,
		RouteName:          route.Name,
		SubRouteID:         subID,
		SubRouteName:       subName,
		UserID:             userID,
		ExitNodeID:         strconv.FormatInt(route.ExitNodeID, 10),
		Domain:             RouteDomain(route, subflow, nodes),
		EncryptionPassword: password,
		Secrets:            RouteSecrets(route, subflow, nodes),
		Transport:          routePlain(route, subflow),
	}
	settings, err := descriptor.ClientConfig(params)
	if err != nil {
		return app.Settings{}, err
	}
	settings.Transport, err = MergeTransport(settings.Transport, routePlain(route, subflow))
	if err != nil {
		return app.Settings{}, err
	}

	settings.Transport, err = descriptor.FinalizeRouteTransport(params, settings.Transport)
	if err != nil {
		return app.Settings{}, err
	}

	settings.Transport, err = pinRouteNamespace(settings.Transport, subflow.Type, params)
	if err != nil {
		return app.Settings{}, err
	}

	settings.Transport = app.SanitizeClientTransportForKind(subflow.Type, settings.Transport)

	settings.Transport = pinTransportUserID(settings.Transport, userID, subflow.Type)
	normalizeSettings(&settings, route, descriptor, userID, password)
	return settings, nil
}

func pinTransportUserID(raw json.RawMessage, userID, kind string) json.RawMessage {
	userID = strings.TrimSpace(userID)
	if userID == "" || len(raw) == 0 {
		return raw
	}
	descriptor, ok := app.DescriptorFor(kind)
	if !ok {
		return raw
	}
	field, ok := descriptor.FieldByRole(app.RoleIdentity)
	if !ok || field.Key == "" {
		return raw
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return raw
	}
	encoded, err := json.Marshal(userID)
	if err != nil {
		return raw
	}
	obj[field.Key] = encoded
	out, err := json.Marshal(obj)
	if err != nil {
		return raw
	}
	return out
}

func ExitSettings(route panelstore.Route, subflow panelstore.RouteSubflow, nodes NodeSet, users []auth.UserSpec) (app.Settings, error) {
	descriptor, ok := app.DescriptorFor(subflow.Type)
	if !ok || descriptor.Caps.Server == nil {
		return app.Settings{}, fmt.Errorf("routeplan: transport %q does not provide an exit config", subflow.Type)
	}
	node, ok := endpoint(route, subflow, nodes)
	if !ok {
		return app.Settings{}, fmt.Errorf("routeplan: route %d: endpoint node is missing", route.ID)
	}
	password := routePassword(node)
	subID, subName := subflowIdentity(route, subflow)
	params := app.RouteParams{
		Role:               app.RouteRoleExit,
		RouteID:            route.ID,
		RouteName:          route.Name,
		SubRouteID:         subID,
		SubRouteName:       subName,
		ExitNodeID:         strconv.FormatInt(route.ExitNodeID, 10),
		Domain:             RouteDomain(route, subflow, nodes),
		EncryptionPassword: password,
		Secrets:            RouteSecrets(route, subflow, nodes),
		Transport:          routePlain(route, subflow),
	}
	settings, err := descriptor.ExitConfig(params)
	if err != nil {
		return app.Settings{}, err
	}
	settings.Transport, err = MergeTransport(settings.Transport, routePlain(route, subflow))
	if err != nil {
		return app.Settings{}, err
	}
	settings.Transport, err = descriptor.FinalizeRouteTransport(params, settings.Transport)
	if err != nil {
		return app.Settings{}, err
	}

	settings.Transport, err = pinRouteNamespace(settings.Transport, subflow.Type, params)
	if err != nil {
		return app.Settings{}, err
	}
	if descriptor.Caps.Multiuser != nil {
		patched, changed, patchErr := app.ForceMultiuserUsersForKind(subflow.Type, settings.Transport, users)
		if patchErr != nil {
			return app.Settings{}, patchErr
		}
		if changed {
			settings.Transport = patched
		}
	}
	normalizeSettings(&settings, route, descriptor, "", password)
	return settings, nil
}

func MultiRequest(route panelstore.Route, nodes NodeSet, routesByID map[int64]panelstore.Route, identity Identity, users []auth.UserSpec, server bool) (app.MultiRequest, error) {
	descriptor, ok := app.DescriptorFor(route.TransportType)
	if !ok || descriptor.Caps.Multi == nil {
		return app.MultiRequest{}, fmt.Errorf("routeplan: transport %q is not a multi composer", route.TransportType)
	}
	userID := strings.TrimSpace(identity.UserID)
	if !server && userID == "" {
		return app.MultiRequest{}, fmt.Errorf("routeplan: route %d: client settings require a real user identity", route.ID)
	}
	req := app.MultiRequest{
		Strategy:   route.MultiStrategy,
		RouteID:    route.ID,
		RouteName:  route.Name,
		UserID:     userID,
		ExitNodeID: strconv.FormatInt(route.ExitNodeID, 10),
	}
	if exit, ok := nodes[route.ExitNodeID]; ok {
		req.EncryptionPassword = routePassword(exit)
	}
	if !server {
		if key := strings.TrimSpace(identity.EncryptionPassword); key != "" {
			req.EncryptionPassword = key
		}
	}
	for _, sf := range Subflows(route, routesByID) {
		var settings app.Settings
		var err error
		if server {
			settings, err = ExitSettings(route, sf, nodes, users)
		} else {
			settings, err = ClientSettings(route, sf, nodes, Identity{UserID: userID, EncryptionPassword: identity.EncryptionPassword})
		}
		if err != nil {
			return app.MultiRequest{}, err
		}
		advanced := app.NewValues()
		for key, value := range sf.Advanced {
			advanced[key] = value
		}
		if len(advanced) == 0 {
			advanced = nil
		}
		req.Subflows = append(req.Subflows, app.SubflowSpec{
			Type:        settings.Type,
			Name:        route.Name,
			Transport:   settings.Transport,
			Advanced:    advanced,
			RateLimitKB: sf.RateLimitKB,
		})
	}
	return req, nil
}

func MultiSettings(route panelstore.Route, nodes NodeSet, routesByID map[int64]panelstore.Route, identity Identity, users []auth.UserSpec, server bool) (app.Settings, error) {
	descriptor, ok := app.DescriptorFor(route.TransportType)
	if !ok || descriptor.Caps.Multi == nil {
		return app.Settings{}, fmt.Errorf("routeplan: transport %q is not a multi composer", route.TransportType)
	}
	req, err := MultiRequest(route, nodes, routesByID, identity, users, server)
	if err != nil {
		return app.Settings{}, err
	}
	if err := descriptor.Caps.Multi.Validate(req); err != nil {
		return app.Settings{}, fmt.Errorf("routeplan: route %d: %w", route.ID, err)
	}
	if server {
		return descriptor.Caps.Multi.BuildExit(req)
	}
	return descriptor.Caps.Multi.BuildSubscription(req)
}

func RouteSettings(route panelstore.Route, nodes NodeSet, routesByID map[int64]panelstore.Route, identity Identity, server bool, users []auth.UserSpec) (app.Settings, error) {
	if descriptor, ok := app.DescriptorFor(route.TransportType); ok && descriptor.Caps.Multi != nil {
		return MultiSettings(route, nodes, routesByID, identity, users, server)
	}
	sf := panelstore.RouteSubflow{
		Type:        route.TransportType,
		Transport:   route.Transport,
		RelayNodeID: route.RelayNodeID,
	}
	if server {
		return ExitSettings(route, sf, nodes, users)
	}
	return ClientSettings(route, sf, nodes, identity)
}
