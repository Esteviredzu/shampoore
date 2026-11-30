package panel

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

func TestDeployRouteQueuesAffectedNodes(t *testing.T) {
	api, store, deployer, _ := newControlTestAPI(t)
	topo := seedTopology(t, store)
	multi, err := store.CreateRoute(t.Context(), panelstore.Route{
		Name:          "bond-deploy-route",
		TransportType: TransportMulti,
		MultiStrategy: MultiStrategyBond,
		SubRouteIDs:   []int64{topo.routes[0].ID, topo.routes[1].ID},
		Enabled:       true,
	})
	if err != nil {
		t.Fatalf("create multi: %v", err)
	}

	rec := perform(api.Handler(), http.MethodPost, "/api/routes/"+itoa(multi.ID)+"/deploy", "", authRequest())
	if rec.Code != http.StatusAccepted {
		t.Fatalf("route deploy = %d: %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Queued []struct {
			ID int64 `json:"id"`
		} `json:"queued"`
		Skipped []struct {
			ID     int64  `json:"id"`
			Reason string `json:"reason"`
		} `json:"skipped"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Queued) != 2 || len(resp.Skipped) != 0 {
		t.Fatalf("route deploy response = %+v", resp)
	}
	waitFor(t, "route deploys", 5*time.Second, func() bool { return deployCalls(deployer) >= 2 })

	deployer.mu.Lock()
	ids := append([]int64(nil), deployer.deployedIDs...)
	deployer.mu.Unlock()
	seen := map[int64]bool{}
	for _, id := range ids {
		seen[id] = true
	}
	if !seen[topo.relay.ID] || !seen[topo.exit.ID] {
		t.Fatalf("deployed nodes = %v, want relay %d and exit %d", ids, topo.relay.ID, topo.exit.ID)
	}
}
