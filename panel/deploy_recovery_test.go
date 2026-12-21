package panel

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

func TestDeployPendingRecoversStuckDeployingNode(t *testing.T) {
	api, store, deployer, _ := newControlTestAPI(t)
	h := api.Handler()

	rec := perform(h, http.MethodPost, "/api/nodes", `{"name":"stuck","ssh_host":"203.0.113.210","is_exit":true}`, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create = %d: %s", rec.Code, rec.Body.String())
	}
	var node panelstore.Node
	if err := json.Unmarshal(rec.Body.Bytes(), &node); err != nil {
		t.Fatal(err)
	}

	if err := store.SetNodeStatus(context.Background(), node.ID, panelstore.NodeStatusDeploying, ""); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkNodesNeedDeploy(context.Background(), []int64{node.ID}); err != nil {
		t.Fatal(err)
	}
	if api.deployRunning(node.ID) {
		t.Fatal("the test needs a stuck status without a job")
	}

	before := deployCalls(deployer)
	rec = perform(h, http.MethodPost, "/api/nodes/deploy-pending", "", authRequest())
	if rec.Code != http.StatusAccepted {
		t.Fatalf("deploy-pending = %d: %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Queued  []deployNodeRef `json:"queued"`
		Skipped []deployNodeRef `json:"skipped"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Queued) != 1 || resp.Queued[0].ID != node.ID {
		t.Fatalf("queued = %+v, skipped = %+v; a stuck node must be re-deployable", resp.Queued, resp.Skipped)
	}
	waitFor(t, "the stuck node to redeploy", 5*time.Second, func() bool {
		return deployCalls(deployer) > before
	})
}

func TestFailedDeployRecordsAnOutcome(t *testing.T) {
	api, store, _, _ := newControlTestAPI(t)
	h := api.Handler()

	rec := perform(h, http.MethodPost, "/api/nodes", `{"name":"recover","ssh_host":"203.0.113.211","is_exit":true}`, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create = %d: %s", rec.Code, rec.Body.String())
	}
	var node panelstore.Node
	if err := json.Unmarshal(rec.Body.Bytes(), &node); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	outcome := api.performDeploy(ctx, node.ID, "test cancel")
	if outcome.err == nil {
		t.Fatal("a cancelled deploy reported success")
	}

	stored, err := store.GetNode(context.Background(), node.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status == panelstore.NodeStatusDeploying {
		t.Fatalf("a cancelled deploy left the node in %q", stored.Status)
	}
	if stored.LastError == "" {
		t.Fatal("a cancelled deploy recorded no error")
	}
}
