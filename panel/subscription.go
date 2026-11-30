package panel

import (
	"net/http"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/routeplan"
)

type OfflineBundle struct {
	Name  string   `json:"name"`
	Links []string `json:"links"`
}

func (a *API) offlineBundle(r *http.Request, user panelstore.User) (OfflineBundle, error) {
	settings, err := a.subscriptionSettings(r, user)
	if err != nil {
		return OfflineBundle{}, err
	}
	bundle := OfflineBundle{
		Name:  strings.TrimSpace(user.Name),
		Links: make([]string, 0, len(settings)),
	}
	if bundle.Name == "" {
		bundle.Name = user.ID
	}
	for i := range settings {
		link, err := app.EncodeURL(&settings[i])
		if err != nil {
			if a.logger != nil {
				a.logger.Warn("panel: encode offline bundle link: ", err)
			}
			continue
		}
		bundle.Links = append(bundle.Links, link)
	}
	return bundle, nil
}

func (a *API) subscriptionSettings(r *http.Request, user panelstore.User) ([]app.Settings, error) {
	routes, err := a.store.ListRoutes(r.Context())
	if err != nil {
		return nil, err
	}
	nodes, err := a.store.ListNode(r.Context())
	if err != nil {
		return nil, err
	}
	byID := make(map[int64]panelstore.Node, len(nodes))
	for _, n := range nodes {
		byID[n.ID] = n
	}
	routeByID := make(map[int64]panelstore.Route, len(routes))
	for _, route := range routes {
		routeByID[route.ID] = route
	}

	out := make([]app.Settings, 0, len(routes))
	for _, route := range orderedRoutesForUser(routes, user) {
		if !route.Enabled {
			continue
		}
		identity := a.subscriptionIdentity(user)
		if route.TransportType != "" {
			if descriptor, ok := app.DescriptorFor(route.TransportType); ok && descriptor.Caps.Multi != nil {
				settings, err := multiRouteSettings(route, routeByID, byID, identity)
				if err != nil {
					if a.logger != nil {
						a.logger.Warn("panel: skip multi route: ", err)
					}
					continue
				}
				out = append(out, settings)
				continue
			}
		}
		if settings, ok := singleRouteSettings(route, byID, identity); ok {
			out = append(out, settings)
		}
	}
	return out, nil
}

func orderedRoutesForUser(routes []panelstore.Route, user panelstore.User) []panelstore.Route {
	if len(user.AllowedRouteIDs) == 0 {
		return routes
	}
	byID := make(map[int64]panelstore.Route, len(routes))
	for _, route := range routes {
		byID[route.ID] = route
	}
	out := make([]panelstore.Route, 0, len(user.AllowedRouteIDs))
	for _, id := range user.AllowedRouteIDs {
		if route, ok := byID[id]; ok {
			out = append(out, route)
		}
	}
	return out
}

func (a *API) subscriptionIdentity(user panelstore.User) routeplan.Identity {
	return routeplan.Identity{UserID: user.ID, EncryptionPassword: user.EncryptionPassword}
}

func singleRouteSettings(route panelstore.Route, byID map[int64]panelstore.Node, identity routeplan.Identity) (app.Settings, bool) {
	settings, err := routeplan.RouteSettings(route, routeplan.NewNodeSetFromMap(byID), nil, identity, false, nil)
	if err != nil {
		return app.Settings{}, false
	}
	return settings, true
}

func multiRouteSettings(
	route panelstore.Route,
	routeByID map[int64]panelstore.Route,
	byID map[int64]panelstore.Node,
	identity routeplan.Identity,
) (app.Settings, error) {
	return routeplan.MultiSettings(route, routeplan.NewNodeSetFromMap(byID), routeByID, identity, nil, false)
}
