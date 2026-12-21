package panel

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/control"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/panelstore/apppolicy"
	"github.com/Esteviredzu/shampoore/internal/provisioner"
)

type fakeDeployer struct {
	mu           sync.Mutex
	calls        int
	cleanupCalls int
	serviceCalls int
	deployedIDs  []int64
	lastRunning  bool
	started      chan struct{}
	block        chan struct{}
	once         sync.Once
	err          error
	cleanupErr   error
	serviceErr   error
}

func (f *fakeDeployer) CleanupNode(_ context.Context, node panelstore.Node) (*provisioner.CleanupResult, error) {
	f.mu.Lock()
	f.cleanupCalls++
	err := f.cleanupErr
	f.mu.Unlock()
	result := &provisioner.CleanupResult{NodeID: node.ID, Success: err == nil}
	if err != nil {
		result.Steps = []provisioner.Step{{Name: "cleanup", Error: err.Error()}}
		return result, err
	}
	result.Steps = []provisioner.Step{{Name: "cleanup", Output: "ok"}}
	return result, nil
}

func (f *fakeDeployer) DeployNode(_ context.Context, node panelstore.Node) (*provisioner.DeployResult, error) {
	f.mu.Lock()
	f.calls++
	f.deployedIDs = append(f.deployedIDs, node.ID)
	f.mu.Unlock()
	if f.started != nil {
		f.once.Do(func() { close(f.started) })
	}
	if f.block != nil {
		<-f.block
	}
	if f.err != nil {
		return &provisioner.DeployResult{NodeID: node.ID, Steps: []provisioner.Step{{Name: "fake", Error: f.err.Error()}}}, f.err
	}
	return &provisioner.DeployResult{NodeID: node.ID, Success: true, Steps: []provisioner.Step{{Name: "fake", Output: "ok"}}}, nil
}

func (f *fakeDeployer) SetNodeRunning(_ context.Context, node panelstore.Node, running bool) (*provisioner.ServiceResult, error) {
	f.mu.Lock()
	f.serviceCalls++
	f.lastRunning = running
	err := f.serviceErr
	f.mu.Unlock()
	result := &provisioner.ServiceResult{NodeID: node.ID, Running: running, Success: err == nil}
	if err != nil {
		result.Steps = []provisioner.Step{{Name: "fake service", Error: err.Error()}}
		return result, err
	}
	result.Steps = []provisioner.Step{{Name: "fake service", Output: "ok"}}
	return result, nil
}

func newControlTestAPI(t *testing.T) (*API, *panelstore.Store, *fakeDeployer, string) {
	t.Helper()
	dir := t.TempDir()
	store, err := panelstore.Open(context.Background(), filepath.Join(dir, "panel.db"),
		panelstore.WithTransportPolicy(apppolicy.Policy{}))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	deployer := &fakeDeployer{}
	api := New(
		control.NewClient(filepath.Join(dir, "control.sock")),
		&fakeManager{},
		logging.New("panel-test", false),
		"secret-token",
		nil,
		"",
		WithStore(store),
		WithProvisioner(deployer),
		WithPublicURL("https://panel.example.com"),
	)
	return api, store, deployer, dir
}

func authRequest() func(*http.Request) {
	return func(r *http.Request) { r.Header.Set("Authorization", "Bearer secret-token") }
}

func itoa(v int64) string { return strconv.FormatInt(v, 10) }

func TestControlPlaneRequiresAdminAuth(t *testing.T) {
	api, _, _, _ := newControlTestAPI(t)
	rec := perform(api.Handler(), http.MethodGet, "/api/nodes", "", nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthorized status = %d, want 401", rec.Code)
	}
	rec = perform(api.Handler(), http.MethodGet, "/api/nodes", "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("authorized status = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
}

func TestControlPlaneNodeRouteUserCRUD(t *testing.T) {
	api, store, _, _ := newControlTestAPI(t)
	h := api.Handler()

	relayBody := `{
		"name":"relay-de","ssh_host":"203.0.113.10","is_relay":true
	}`
	rec := perform(h, http.MethodPost, "/api/nodes", relayBody, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create relay = %d: %s", rec.Code, rec.Body.String())
	}
	var relay panelstore.Node
	if err := json.Unmarshal(rec.Body.Bytes(), &relay); err != nil {
		t.Fatal(err)
	}
	if relay.ID == 0 || !relay.NeedsDeploy {
		t.Fatalf("relay not initialized: %+v", relay)
	}
	storedRelay, err := store.GetNode(context.Background(), relay.ID)
	if err != nil {
		t.Fatal(err)
	}
	if storedRelay.NodeSecret == "" {
		t.Fatalf("relay node secret was not generated: %+v", storedRelay)
	}
	if strings.Contains(rec.Body.String(), `"transports"`) {
		t.Fatalf("node API still exposes transports: %s", rec.Body.String())
	}

	exitBody := `{"name":"exit-fr","ssh_host":"198.51.100.20","is_exit":true}`
	rec = perform(h, http.MethodPost, "/api/nodes", exitBody, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create exit = %d: %s", rec.Code, rec.Body.String())
	}
	var exit panelstore.Node
	_ = json.Unmarshal(rec.Body.Bytes(), &exit)

	routeBody := `{"name":"de-fr","entry_node_id":` + itoa(relay.ID) + `,"exit_node_id":` + itoa(exit.ID) + `,"transport_type":"sws","transport":{"server_url":"wss://ws.example.com","endpoint":"wss://ws.example.com","signal_url":"wss://ws.example.com","url":"wss://ws.example.com","password":"ws-test","bucket":"bucket-test"},"enabled":true}`
	rec = perform(h, http.MethodPost, "/api/routes", routeBody, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create route = %d: %s", rec.Code, rec.Body.String())
	}
	var route panelstore.Route
	_ = json.Unmarshal(rec.Body.Bytes(), &route)

	rec = perform(h, http.MethodPost, "/api/users", `{"name":"Alice","enabled":true}`, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create user = %d: %s", rec.Code, rec.Body.String())
	}
	var created struct {
		panelstore.User
		SubscriptionURL string `json:"subscription_url"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.ID == "" || created.SubToken == "" {
		t.Fatalf("user not initialized: %+v", created)
	}
	if created.SubscriptionURL != "https://panel.example.com/sub/"+created.SubToken {
		t.Fatalf("subscription url = %q", created.SubscriptionURL)
	}

	rec = perform(h, http.MethodGet, "/api/routes", "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("list routes = %d", rec.Code)
	}
	var routes []panelstore.Route
	if err := json.Unmarshal(rec.Body.Bytes(), &routes); err != nil || len(routes) != 1 {
		t.Fatalf("routes = %+v, %v", routes, err)
	}

	rec = perform(h, http.MethodDelete, "/api/routes/"+itoa(route.ID), "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("delete route = %d: %s", rec.Code, rec.Body.String())
	}
	if _, err := store.GetRoute(context.Background(), route.ID); err == nil {
		t.Fatal("route still exists after delete")
	}
}

func TestNodeServiceToggleUpdatesStatus(t *testing.T) {
	api, store, deployer, _ := newControlTestAPI(t)
	h := api.Handler()

	rec := perform(h, http.MethodPost, "/api/nodes", `{"name":"relay","ssh_host":"203.0.113.1","is_relay":true}`, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create node = %d: %s", rec.Code, rec.Body.String())
	}
	var node panelstore.Node
	_ = json.Unmarshal(rec.Body.Bytes(), &node)

	rec = perform(h, http.MethodPost, "/api/nodes/"+itoa(node.ID)+"/deploy", "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("deploy = %d: %s", rec.Code, rec.Body.String())
	}

	rec = perform(h, http.MethodPost, "/api/nodes/"+itoa(node.ID)+"/stop", "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("stop services = %d: %s", rec.Code, rec.Body.String())
	}
	var result provisioner.ServiceResult
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatalf("decode stop result: %v", err)
	}
	if result.Running || !result.Success {
		t.Fatalf("stop result = %+v", result)
	}
	got, err := store.GetNode(context.Background(), node.ID)
	if err != nil {
		t.Fatalf("get node: %v", err)
	}
	if got.Status != panelstore.NodeStatusStopped {
		t.Fatalf("status after stop = %q, want %q", got.Status, panelstore.NodeStatusStopped)
	}
	if deployer.serviceCalls != 1 || deployer.lastRunning {
		t.Fatalf("service calls = %d lastRunning=%v", deployer.serviceCalls, deployer.lastRunning)
	}

	rec = perform(h, http.MethodPost, "/api/nodes/"+itoa(node.ID)+"/start", "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("start services = %d: %s", rec.Code, rec.Body.String())
	}
	got, err = store.GetNode(context.Background(), node.ID)
	if err != nil {
		t.Fatalf("get node: %v", err)
	}
	if got.Status != panelstore.NodeStatusDeployed {
		t.Fatalf("status after start = %q, want %q", got.Status, panelstore.NodeStatusDeployed)
	}
	if deployer.serviceCalls != 2 || !deployer.lastRunning {
		t.Fatalf("service calls = %d lastRunning=%v", deployer.serviceCalls, deployer.lastRunning)
	}
}

func TestDeployNodeAndConflict(t *testing.T) {
	api, store, deployer, _ := newControlTestAPI(t)
	h := api.Handler()
	rec := perform(h, http.MethodPost, "/api/nodes", `{"name":"relay","ssh_host":"203.0.113.1","is_relay":true}`, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create node = %d: %s", rec.Code, rec.Body.String())
	}
	var node panelstore.Node
	_ = json.Unmarshal(rec.Body.Bytes(), &node)

	rec = perform(h, http.MethodPost, "/api/nodes/"+itoa(node.ID)+"/deploy", "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("deploy = %d: %s", rec.Code, rec.Body.String())
	}
	if deployer.calls != 1 {
		t.Fatalf("deploy calls = %d", deployer.calls)
	}
	got, _ := store.GetNode(context.Background(), node.ID)
	if got.Status != panelstore.NodeStatusDeployed {
		t.Fatalf("status = %q", got.Status)
	}

	blocking := &fakeDeployer{started: make(chan struct{}), block: make(chan struct{})}
	api.provisioner = blocking
	done := make(chan int, 1)
	go func() {
		rec := perform(h, http.MethodPost, "/api/nodes/"+itoa(node.ID)+"/deploy", "", authRequest())
		done <- rec.Code
	}()
	<-blocking.started
	second := make(chan int, 1)
	go func() {
		rec := perform(h, http.MethodPost, "/api/nodes/"+itoa(node.ID)+"/deploy", "", authRequest())
		second <- rec.Code
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		api.deployMu.Lock()
		_, queued := api.pending[node.ID]
		api.deployMu.Unlock()
		if queued {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("second deploy was not queued")
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(blocking.block)
	for i, ch := range []chan int{done, second} {
		select {
		case code := <-ch:
			if code != http.StatusOK {
				t.Fatalf("deploy request %d = %d, want 200", i+1, code)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("deploy request %d did not finish", i+1)
		}
	}
	if blocking.calls < 2 {
		t.Fatalf("queued redeploy was not executed: calls = %d", blocking.calls)
	}
}

func TestControlPlaneRejectsDuplicateRelayDomain(t *testing.T) {
	api, store, _, _ := newControlTestAPI(t)
	h := api.Handler()
	ctx := context.Background()
	relay, err := store.CreateNode(ctx, panelstore.Node{Name: "relay-domain", SSHHost: "203.0.113.44", IsRelay: true})
	if err != nil {
		t.Fatal(err)
	}
	exit, err := store.CreateNode(ctx, panelstore.Node{Name: "exit-domain", SSHHost: "198.51.100.44", IsExit: true})
	if err != nil {
		t.Fatal(err)
	}
	first := `{"name":"domain-a","relay_node_id":` + itoa(relay.ID) + `,"exit_node_id":` + itoa(exit.ID) +
		`,"transport_type":"sws","transport":{"server_url":"wss://ws.example.com"},"enabled":true}`
	if rec := perform(h, http.MethodPost, "/api/routes", first, authRequest()); rec.Code != http.StatusCreated {
		t.Fatalf("first route = %d: %s", rec.Code, rec.Body.String())
	}
	duplicate := `{"name":"domain-b","relay_node_id":` + itoa(relay.ID) + `,"exit_node_id":` + itoa(exit.ID) +
		`,"transport_type":"silo","transport":{"endpoint":"ws.example.com"},"enabled":true}`
	if rec := perform(h, http.MethodPost, "/api/routes", duplicate, authRequest()); rec.Code != http.StatusConflict {
		t.Fatalf("duplicate domain = %d, want 409: %s", rec.Code, rec.Body.String())
	}
	other := `{"name":"domain-c","relay_node_id":` + itoa(relay.ID) + `,"exit_node_id":` + itoa(exit.ID) +
		`,"transport_type":"silo","transport":{"endpoint":"s3.example.com"},"enabled":true}`
	if rec := perform(h, http.MethodPost, "/api/routes", other, authRequest()); rec.Code != http.StatusCreated {
		t.Fatalf("distinct domain = %d: %s", rec.Code, rec.Body.String())
	}
}

func TestControlPlaneNodeIsInfrastructureOnly(t *testing.T) {
	api, _, _, _ := newControlTestAPI(t)
	h := api.Handler()

	createBody := `{
		"name":"relay-infra","ssh_host":"203.0.113.77","is_relay":true,
		"transports":[{"type":"sws","domain":"ws.example.com","enabled":true}],
		"secrets":{"sws_password":"custom-raw"}
	}`
	rec := perform(h, http.MethodPost, "/api/nodes", createBody, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create node = %d: %s", rec.Code, rec.Body.String())
	}
	for _, forbidden := range []string{"transports", "secrets", "generated_secrets", "encryption_cipher"} {
		if strings.Contains(rec.Body.String(), `"`+forbidden+`"`) {
			t.Fatalf("node response leaks %s: %s", forbidden, rec.Body.String())
		}
	}
	var created panelstore.Node
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if !created.NeedsDeploy || created.ConfigRevision == 0 {
		t.Fatalf("new node deploy flags = %+v", created)
	}

	rec = perform(h, http.MethodGet, "/api/nodes/"+itoa(created.ID), "", authRequest())
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "generated_secrets") {
		t.Fatalf("GET node = %d: %s", rec.Code, rec.Body.String())
	}

	updateBody := `{"name":"relay-infra-2","ssh_host":"203.0.113.77","is_relay":true}`
	rec = perform(h, http.MethodPut, "/api/nodes/"+itoa(created.ID), updateBody, authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("update node = %d: %s", rec.Code, rec.Body.String())
	}
	var updated panelstore.Node
	if err := json.Unmarshal(rec.Body.Bytes(), &updated); err != nil {
		t.Fatal(err)
	}
	if updated.ConfigRevision <= created.ConfigRevision || !updated.NeedsDeploy {
		t.Fatalf("update did not bump deploy revision: %+v", updated)
	}
}

func TestControlPlaneMultiRouteAPI(t *testing.T) {
	api, _, _, _ := newControlTestAPI(t)
	h := api.Handler()

	rec := perform(h, http.MethodPost, "/api/nodes", `{
		"name":"relay-multi-api","ssh_host":"203.0.113.60","is_relay":true
	}`, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create relay = %d: %s", rec.Code, rec.Body.String())
	}
	var relay panelstore.Node
	_ = json.Unmarshal(rec.Body.Bytes(), &relay)
	rec = perform(h, http.MethodPost, "/api/nodes", `{"name":"exit-multi-api","ssh_host":"198.51.100.60","is_exit":true}`, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create exit = %d: %s", rec.Code, rec.Body.String())
	}
	var exit panelstore.Node
	_ = json.Unmarshal(rec.Body.Bytes(), &exit)

	var singles []panelstore.Route
	for _, kind := range []string{"sws", "silo"} {
		transport := `{"server_url":"wss://ws.example.com"}`
		if kind == "silo" {
			transport = `{"endpoint":"s3.example.com"}`
		}
		body := `{"name":"multi-api-` + kind + `","entry_node_id":` + itoa(relay.ID) +
			`,"exit_node_id":` + itoa(exit.ID) + `,"transport_type":"` + kind + `","transport":` + transport + `,"enabled":true}`
		rec = perform(h, http.MethodPost, "/api/routes", body, authRequest())
		if rec.Code != http.StatusCreated {
			t.Fatalf("create %s route = %d: %s", kind, rec.Code, rec.Body.String())
		}
		var route panelstore.Route
		_ = json.Unmarshal(rec.Body.Bytes(), &route)
		singles = append(singles, route)
	}

	multiBody := `{"name":"multi-bond-api","transport_type":"multi","multi_strategy":"bond","sub_route_ids":[` +
		itoa(singles[0].ID) + `,` + itoa(singles[1].ID) + `],"enabled":true}`
	rec = perform(h, http.MethodPost, "/api/routes", multiBody, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create multi route = %d: %s", rec.Code, rec.Body.String())
	}
	var multi panelstore.Route
	if err := json.Unmarshal(rec.Body.Bytes(), &multi); err != nil {
		t.Fatal(err)
	}
	if multi.TransportType != TransportMulti || multi.MultiStrategy != MultiStrategyBond {
		t.Fatalf("multi route = %+v", multi)
	}
	if len(multi.SubRouteIDs) != 2 || multi.RelayNodeID != 0 || multi.ExitNodeID != exit.ID {
		t.Fatalf("multi route endpoints/sub-routes = %+v", multi)
	}

	rec = perform(h, http.MethodGet, "/api/routes", "", authRequest())
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"sub_route_ids"`) {
		t.Fatalf("list routes = %d: %s", rec.Code, rec.Body.String())
	}
	var routeViews []panelstore.Route
	if err := json.Unmarshal(rec.Body.Bytes(), &routeViews); err != nil {
		t.Fatal(err)
	}
	for _, view := range routeViews {
		if view.ID != multi.ID {
			continue
		}
		if !strings.Contains(view.Topology, "Shampoore WebSocket (sws)") || !strings.Contains(view.Topology, "Silo") ||
			!strings.Contains(view.Topology, exit.Name) {
			t.Fatalf("multi topology = %q, want both child transports and %q", view.Topology, exit.Name)
		}
		deploy := map[int64]bool{}
		for _, node := range view.DeployNodes {
			deploy[node.ID] = true
		}
		if !deploy[relay.ID] || !deploy[exit.ID] {
			t.Fatalf("multi deploy nodes = %+v, want relay %d and exit %d", view.DeployNodes, relay.ID, exit.ID)
		}
	}

	rec = perform(h, http.MethodDelete, "/api/routes/"+itoa(singles[0].ID), "", authRequest())
	if rec.Code != http.StatusConflict {
		t.Fatalf("delete child route = %d, want 409: %s", rec.Code, rec.Body.String())
	}
	rec = perform(h, http.MethodDelete, "/api/routes/"+itoa(multi.ID), "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("delete multi route = %d: %s", rec.Code, rec.Body.String())
	}
	rec = perform(h, http.MethodDelete, "/api/routes/"+itoa(singles[0].ID), "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("delete child route after multi removal = %d: %s", rec.Code, rec.Body.String())
	}
}

func TestRouteViewExposesEngine(t *testing.T) {
	api, store, _, _ := newControlTestAPI(t)
	h := api.Handler()
	ctx := context.Background()
	relay, err := store.CreateNode(ctx, panelstore.Node{Name: "relay-engine", SSHHost: "203.0.113.61", IsRelay: true})
	if err != nil {
		t.Fatal(err)
	}
	exit, err := store.CreateNode(ctx, panelstore.Node{Name: "exit-engine", SSHHost: "198.51.100.61", IsExit: true})
	if err != nil {
		t.Fatal(err)
	}
	rawBody := `{"name":"engine-raw","relay_node_id":` + itoa(relay.ID) + `,"exit_node_id":` + itoa(exit.ID) +
		`,"transport_type":"sws","transport":{"server_url":"wss://engine.example.com"},"enabled":true}`
	if rec := perform(h, http.MethodPost, "/api/routes", rawBody, authRequest()); rec.Code != http.StatusCreated {
		t.Fatalf("create route = %d: %s", rec.Code, rec.Body.String())
	}

	rec := perform(h, http.MethodGet, "/api/routes", "", authRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("list routes = %d: %s", rec.Code, rec.Body.String())
	}
	for _, key := range []string{`"engine"`, `"transport_label"`, `"engine_label"`} {
		if !strings.Contains(rec.Body.String(), key) {
			t.Fatalf("route view is missing %s: %s", key, rec.Body.String())
		}
	}
	var views []panelstore.Route
	if err := json.Unmarshal(rec.Body.Bytes(), &views); err != nil {
		t.Fatal(err)
	}
	if len(views) != 1 {
		t.Fatalf("routes = %d, want 1", len(views))
	}
	view := views[0]
	if view.TransportType != "sws" {
		t.Fatalf("transport_type = %q, want sws (the stable identifier)", view.TransportType)
	}
	if view.Engine != "sws" {
		t.Fatalf("engine = %q, want sws", view.Engine)
	}
	if view.TransportLabel != "Shampoore WebSocket (sws)" || view.EngineLabel != "Shampoore WebSocket (sws)" {
		t.Fatalf("labels = %q/%q", view.TransportLabel, view.EngineLabel)
	}
}
