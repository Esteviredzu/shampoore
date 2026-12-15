package panel

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
	"github.com/Esteviredzu/shampoore/internal/provisioner"
)

type ctxDeployer struct {
	fakeDeployer

	started   chan struct{}
	release   chan struct{}
	ctxCancel chan bool
}

func newCtxDeployer() *ctxDeployer {
	return &ctxDeployer{
		started:   make(chan struct{}),
		release:   make(chan struct{}),
		ctxCancel: make(chan bool, 4),
	}
}

func (d *ctxDeployer) DeployNode(ctx context.Context, node panelstore.Node) (*provisioner.DeployResult, error) {
	d.mu.Lock()
	d.calls++
	d.mu.Unlock()
	select {
	case d.started <- struct{}{}:
	default:
	}
	<-d.release
	d.ctxCancel <- ctx.Err() != nil
	if ctx.Err() != nil {
		return &provisioner.DeployResult{NodeID: node.ID, Steps: []provisioner.Step{{Name: "fake", Error: ctx.Err().Error()}}}, ctx.Err()
	}
	return &provisioner.DeployResult{NodeID: node.ID, Success: true, Steps: []provisioner.Step{{Name: "fake", Output: "ok"}}}, nil
}

func TestSecondDeployQueuesWithoutCancellingTheFirst(t *testing.T) {
	api, _, _, _ := newControlTestAPI(t)
	h := api.Handler()

	rec := perform(h, http.MethodPost, "/api/nodes", `{"name":"queue-node","ssh_host":"203.0.113.120","is_relay":true}`, authRequest())
	if rec.Code != http.StatusCreated {
		t.Fatalf("create node = %d: %s", rec.Code, rec.Body.String())
	}
	var node panelstore.Node
	if err := json.Unmarshal(rec.Body.Bytes(), &node); err != nil {
		t.Fatal(err)
	}

	deployer := newCtxDeployer()
	api.provisioner = deployer

	first := make(chan int, 1)
	go func() {
		rec := perform(h, http.MethodPost, "/api/nodes/"+itoa(node.ID)+"/deploy", "", authRequest())
		first <- rec.Code
	}()
	select {
	case <-deployer.started:
	case <-time.After(5 * time.Second):
		t.Fatal("first deploy did not start")
	}

	second := make(chan int, 1)
	go func() {
		rec := perform(h, http.MethodPost, "/api/nodes/"+itoa(node.ID)+"/deploy", "", authRequest())
		second <- rec.Code
	}()
	waitFor(t, "second deploy queued", 5*time.Second, func() bool {
		api.deployMu.Lock()
		_, queued := api.pending[node.ID]
		api.deployMu.Unlock()
		return queued
	})

	close(deployer.release)

	select {
	case cancelled := <-deployer.ctxCancel:
		if cancelled {
			t.Fatal("the in-flight deploy was cancelled by a second request")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the first deploy never reported its result")
	}

	for i, ch := range []chan int{first, second} {
		select {
		case code := <-ch:
			if code != http.StatusOK {
				t.Fatalf("deploy request %d = %d, want 200", i+1, code)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("deploy request %d did not finish", i+1)
		}
	}

	waitFor(t, "queued deploy executed", 5*time.Second, func() bool {
		deployer.mu.Lock()
		defer deployer.mu.Unlock()
		return deployer.calls >= 2
	})
}
