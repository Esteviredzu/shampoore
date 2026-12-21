package provisioner

import (
	"bytes"
	"embed"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"text/template"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/auth"
	"github.com/Esteviredzu/shampoore/internal/capability"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/routeplan"
)

//go:embed templates
var templateFS embed.FS

type RenderOptions struct {
	PanelURL   string
	LocalRelay bool
	RuleFiles  []File
	Routes     []panelstore.Route
	Nodes      []panelstore.Node
	Users      []panelstore.User
}

type relaySite struct {
	Upstream string
	Domains  []string

	StripProxyHeaders bool

	Guard *capability.RelayHTTPGuard
}

type relayService struct {
	Name    string
	Compose []byte
}

type relayData struct {
	Node       panelstore.Node
	Sites      []relaySite
	Services   []relayService
	LocalRelay bool
	PanelURL   string
}

func (d relayData) UsesAgent() bool {
	return strings.TrimSpace(d.PanelURL) != "" && strings.TrimSpace(d.Node.NodeSecret) != ""
}

type RenderResult struct {
	Files []File
	Steps []capability.NodeStep
}

type exitData struct {
	Node        panelstore.Node
	Secrets     map[string]string
	PanelURL    string
	ConfigFiles []string
}

func RenderRelay(node panelstore.Node, opts RenderOptions) ([]File, error) {
	result, err := RenderRelayPlan(node, opts)
	if err != nil {
		return nil, err
	}
	return result.Files, nil
}

func RenderRelayPlan(node panelstore.Node, opts RenderOptions) (RenderResult, error) {
	if !node.IsRelay {
		return RenderResult{}, fmt.Errorf("provisioner: node %q is not a relay", node.Name)
	}
	data := relayData{
		Node:       node,
		LocalRelay: opts.LocalRelay,
		PanelURL:   strings.TrimSpace(opts.PanelURL),
	}
	instances, err := routeplan.RelayInstances(node, opts.Routes, opts.Nodes, opts.LocalRelay)
	if err != nil {
		return RenderResult{}, fmt.Errorf("provisioner: relay %q: %w", node.Name, err)
	}
	siteIndex := make(map[string]int)
	seenServices := make(map[string]struct{})
	var steps []capability.NodeStep
	var extraFiles []File
	for _, instance := range instances {
		descriptor, ok := app.DescriptorFor(instance.Kind)
		if !ok || descriptor.Caps.Relay == nil {
			continue
		}
		for _, key := range descriptor.Caps.Relay.RelaySecrets() {
			if strings.TrimSpace(instance.Secrets[key]) == "" {
				return RenderResult{}, fmt.Errorf("provisioner: relay %q has no %s for route %d (%s)",
					node.Name, key, instance.RouteID, instance.Kind)
			}
		}
		asset, err := descriptor.Caps.Relay.RelayAsset(capability.RelayContext{
			NodeID:       node.ID,
			NodeName:     node.Name,
			Domain:       instance.Domain,
			LocalRelay:   opts.LocalRelay,
			Secrets:      instance.Secrets,
			ServiceName:  instance.ServiceName,
			Ports:        instance.Ports,
			RouteID:      instance.RouteID,
			SubflowIndex: instance.SubflowIndex,
			RouteIDs:     []int64{instance.RouteID},
			ExitDomains:  []string{instance.Domain},
		})
		if err != nil {
			return RenderResult{}, fmt.Errorf("provisioner: relay %q: %w", node.Name, err)
		}
		name := strings.TrimSpace(asset.Name)
		if name == "" {
			name = instance.ServiceName
		}
		if _, ok := seenServices[name]; !ok && len(asset.Compose) > 0 {
			seenServices[name] = struct{}{}
			data.Services = append(data.Services, relayService{Name: name, Compose: asset.Compose})
		}
		for _, file := range asset.Files {
			extraFiles = append(extraFiles, File{Name: file.Name, Mode: file.Mode, Data: file.Data})
		}
		steps = append(steps, asset.Steps...)

		upstream := strings.TrimSpace(asset.Upstream)
		if opts.LocalRelay {
			if local := strings.TrimSpace(asset.LocalUpstream); local != "" {
				upstream = local
			} else if loopback := loopbackUpstream(upstream); loopback != "" {
				upstream = loopback
			}
		}
		if upstream == "" {
			continue
		}
		idx, ok := siteIndex[upstream]
		if !ok {
			idx = len(data.Sites)
			siteIndex[upstream] = idx
			data.Sites = append(data.Sites, relaySite{Upstream: upstream})
		}
		data.Sites[idx].Domains = append(data.Sites[idx].Domains, instance.Domain)
		if asset.StripProxyHeaders {
			data.Sites[idx].StripProxyHeaders = true
		}
		if asset.HTTP != nil {
			data.Sites[idx].Guard = asset.HTTP
		}
	}
	if len(data.Sites) == 0 {
		return RenderResult{Files: emptyRelayFiles(data)}, nil
	}
	fileList, err := renderTemplates("templates/relay/*.tmpl", data)
	if err != nil {
		return RenderResult{}, err
	}
	fileList = append(fileList, extraFiles...)
	if data.UsesAgent() {
		fileList = append(fileList, agentEnvFile(data.Node, data.PanelURL))
	}
	return RenderResult{Files: fileList, Steps: steps}, nil
}

func loopbackUpstream(upstream string) string {
	upstream = strings.TrimSpace(upstream)
	if upstream == "" {
		return ""
	}
	_, port, err := net.SplitHostPort(upstream)
	if err != nil {
		return ""
	}
	return net.JoinHostPort("127.0.0.1", port)
}

func emptyRelayFiles(data relayData) []File {
	compose := "services:\n"
	files := []File{}
	if data.UsesAgent() {
		compose += "  node-agent:\n" +
			"    image: debian:bookworm-slim\n" +
			"    restart: unless-stopped\n" +
			"    command:\n" +
			"      - /opt/shampoore/bin/shampoore-node-agent\n" +
			"    env_file:\n" +
			"      - ./agent.env\n" +
			"    volumes:\n" +
			"      - ./bin/shampoore-node-agent:/opt/shampoore/bin/shampoore-node-agent:ro\n" +
			"      - agent_state:/opt/shampoore/state\n" +
			"      - /etc/ssl/certs:/etc/ssl/certs:ro\n" +
			"volumes:\n" +
			"  agent_state:\n"
		files = append(files, agentEnvFile(data.Node, data.PanelURL))
	}
	return append(files, File{Name: "docker-compose.yml", Mode: 0o600, Data: []byte(compose)})
}

func agentEnvFile(node panelstore.Node, panelURL string) File {
	data := fmt.Sprintf("PANEL_URL=%s\nNODE_ID=%d\nNODE_SECRET=%s\n"+
		"CONTROL_SOCKET=/run/shampoore/shampoore.sock\n"+
		"CONFIGS_DIR=/opt/shampoore/configs\n"+
		"STATE_FILE=/opt/shampoore/state/agent-state.json\nINTERVAL=2s\n",
		panelURL, node.ID, node.NodeSecret)
	return File{Name: "agent.env", Mode: 0o600, Data: []byte(data)}
}

func RenderExit(node panelstore.Node, routes []panelstore.Route, nodes []panelstore.Node, opts RenderOptions) ([]File, error) {
	if !node.IsExit {
		return nil, fmt.Errorf("provisioner: node %q is not an exit", node.Name)
	}
	panelURL := strings.TrimSpace(opts.PanelURL)
	if panelURL == "" {
		return nil, fmt.Errorf("provisioner: panel public URL is required for the exit agent")
	}
	nodeSet := routeplan.NewNodeSet(nodes)
	data := exitData{
		Node:     node,
		Secrets:  cloneSecrets(node.GeneratedSecrets),
		PanelURL: panelURL,
	}

	var configFiles []File
	routesByID := make(map[int64]panelstore.Route, len(routes))
	for _, route := range routes {
		routesByID[route.ID] = route
	}
	now := time.Now()

	for _, route := range routeplan.StandaloneRoutes(routes) {
		if !route.Enabled {
			continue
		}
		users := routeUsers(route, node.ID, opts.Users, now)
		settings, err := routeplan.RouteSettings(route, nodeSet, routesByID, routeplan.Identity{}, true, users)
		if err != nil {
			return nil, fmt.Errorf("provisioner: route %d: %w", route.ID, err)
		}
		raw, err := marshalEnabledSettings(settings)
		if err != nil {
			return nil, err
		}
		name := "configs/" + configFileName(route) + ".json"
		data.ConfigFiles = append(data.ConfigFiles, name)
		configFiles = append(configFiles, File{Name: name, Mode: 0o600, Data: raw})
	}

	out, err := renderTemplates("templates/exit/*.tmpl", data)
	if err != nil {
		return nil, err
	}
	if len(opts.RuleFiles) == 0 {
		out = append(out, File{Name: "rules/.keep", Mode: 0o644})
	} else {
		out = append(out, opts.RuleFiles...)
	}
	out = append(out, configFiles...)
	return out, nil
}

func mergeRoleFiles(relayFiles, exitFiles []File) ([]File, error) {
	var relayCompose, exitCompose []byte
	out := make([]File, 0, len(relayFiles)+len(exitFiles))

	seen := make(map[string]struct{}, len(relayFiles)+len(exitFiles))
	appendFile := func(f File) {
		if _, ok := seen[f.Name]; ok {
			return
		}
		seen[f.Name] = struct{}{}
		out = append(out, f)
	}
	for _, f := range relayFiles {
		if f.Name == "docker-compose.yml" {
			relayCompose = f.Data
			continue
		}
		appendFile(f)
	}
	for _, f := range exitFiles {
		if f.Name == "docker-compose.yml" {
			exitCompose = f.Data
			continue
		}
		appendFile(f)
	}
	if len(relayCompose) == 0 || len(exitCompose) == 0 {
		return nil, fmt.Errorf("provisioner: combined role is missing a compose file")
	}
	var relayMap, exitMap map[string]any
	if err := yaml.Unmarshal(relayCompose, &relayMap); err != nil {
		return nil, fmt.Errorf("provisioner: decode relay compose: %w", err)
	}
	if err := yaml.Unmarshal(exitCompose, &exitMap); err != nil {
		return nil, fmt.Errorf("provisioner: decode exit compose: %w", err)
	}
	mergeMaps(relayMap, exitMap)
	merged, err := yaml.Marshal(relayMap)
	if err != nil {
		return nil, fmt.Errorf("provisioner: encode combined compose: %w", err)
	}
	out = append(out, File{Name: "docker-compose.yml", Mode: 0o600, Data: merged})
	return out, nil
}

func mergeMaps(dst, src map[string]any) {
	for k, v := range src {
		if dm, ok := dst[k].(map[string]any); ok {
			if sm, ok := v.(map[string]any); ok {
				mergeMaps(dm, sm)
				continue
			}
		}
		dst[k] = v
	}
}

func cloneSecrets(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func configFileName(route panelstore.Route) string {
	return fmt.Sprintf("route-%d", route.ID)
}

func routeUsers(route panelstore.Route, exitNodeID int64, subscribed []panelstore.User, now time.Time) []auth.UserSpec {
	exitID := fmt.Sprintf("%d", exitNodeID)
	specs := make([]auth.UserSpec, 0, len(subscribed))
	seen := make(map[string]struct{}, len(subscribed))
	add := func(spec auth.UserSpec) {
		spec.UserID = strings.TrimSpace(spec.UserID)
		if spec.UserID == "" {
			return
		}
		if _, ok := seen[spec.UserID]; ok {
			return
		}
		seen[spec.UserID] = struct{}{}
		spec.Enabled = true
		spec.AllowedExits = []string{exitID}
		specs = append(specs, spec)
	}

	for _, u := range subscribed {
		if !u.Active(now) {
			continue
		}
		add(auth.UserSpec{
			UserID:             u.ID,
			ExpiresAt:          u.ExpiresAt,
			TrafficLimitBytes:  u.TrafficLimitBytes,
			MaxSpeedKBps:       u.MaxSpeedKBps,
			EncryptionPassword: u.EncryptionPassword,
		})
	}
	return specs
}

func marshalEnabledSettings(settings app.Settings) ([]byte, error) {
	raw, err := json.MarshalIndent(settings, "", "  ")
	if err != nil {
		return nil, err
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, err
	}
	obj["enabled"] = json.RawMessage("true")
	raw, err = json.MarshalIndent(obj, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
}

func renderTemplates(pattern string, data any) ([]File, error) {
	tmpl, err := template.New("").Option("missingkey=error").ParseFS(templateFS, pattern)
	if err != nil {
		return nil, fmt.Errorf("provisioner: parse templates: %w", err)
	}
	out := make([]File, 0, len(tmpl.Templates()))
	for _, t := range tmpl.Templates() {
		name := t.Name()
		if !strings.HasSuffix(name, ".tmpl") {
			continue
		}
		var buf bytes.Buffer
		if err := t.Execute(&buf, data); err != nil {
			return nil, fmt.Errorf("provisioner: render %s: %w", name, err)
		}
		outName := strings.TrimPrefix(name, "templates/relay/")
		outName = strings.TrimPrefix(outName, "templates/exit/")
		outName = strings.TrimSuffix(outName, ".tmpl")
		mode := int64(0o644)
		if strings.HasSuffix(outName, ".env") || strings.HasSuffix(outName, ".yaml") ||
			strings.HasSuffix(outName, ".yml") {
			mode = 0o600
		}
		out = append(out, File{Name: outName, Mode: mode, Data: buf.Bytes()})
	}
	return out, nil
}
