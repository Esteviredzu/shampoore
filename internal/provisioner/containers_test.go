package provisioner

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

func shortenContainerWait(t *testing.T) {
	t.Helper()
	prevAttempts, prevInterval := containerWaitAttempts, containerWaitInterval
	containerWaitAttempts = 3
	containerWaitInterval = time.Millisecond
	t.Cleanup(func() {
		containerWaitAttempts, containerWaitInterval = prevAttempts, prevInterval
	})
}

func TestParseContainerStatesTrimsDockerName(t *testing.T) {
	states := parseContainerStates("/shampoore-server running\n/shampoore-caddy created\n\ngarbage\n")
	if len(states) != 2 {
		t.Fatalf("states = %+v", states)
	}
	if states[0].Name != "shampoore-server" || states[0].State != containerStateRunning {
		t.Fatalf("first state = %+v", states[0])
	}
	if states[1].Name != "shampoore-caddy" || states[1].State != containerStateCreated {
		t.Fatalf("second state = %+v", states[1])
	}
	if !states[0].running() || states[1].running() {
		t.Fatalf("running() misreports the states: %+v", states)
	}
}

func TestInspectContainersCommandQuotesIDs(t *testing.T) {
	cmd := inspectContainersCommand("", []string{"abc", "id-2"})
	if !strings.Contains(cmd, "docker inspect --format") {
		t.Fatalf("command = %q", cmd)
	}
	if !strings.Contains(cmd, "abc") || !strings.Contains(cmd, "id-2") {
		t.Fatalf("ids are missing: %q", cmd)
	}
	if !strings.Contains(cmd, `'{{.Name}} {{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{else}}-{{end}}'`) {
		t.Fatalf("format is not quoted: %q", cmd)
	}
}

func TestComposeContainerIDsCommandUsesComposeFile(t *testing.T) {
	cmd := composeContainerIDsCommand("docker compose")
	if cmd != "docker compose -f "+shampooreComposeFile+" ps -a -q" {
		t.Fatalf("command = %q", cmd)
	}
}

func TestDeployNodeStartsContainerLeftInCreated(t *testing.T) {
	shortenContainerWait(t)
	relay, exit, route := exitFixture()
	store := &fakeStore{nodes: []panelstore.Node{relay, exit}, routes: []panelstore.Route{route}}
	remote := &fakeRemote{failOnce: map[string]bool{}}
	remote.seedContainers(map[string]string{
		"shampoore-server": containerStateCreated,
		"shampoore-caddy":  containerStateRunning,
	})

	p := New(store, Options{
		PanelURL:    "https://panel.example.com",
		LocalBinDir: writeFakeBinaries(t),
		Dial:        func(context.Context, panelstore.Node) (Remote, error) { return remote, nil },
	})
	result, err := p.DeployNode(context.Background(), exit)
	if err != nil {
		t.Fatalf("deploy: %v", err)
	}
	if !result.Success {
		t.Fatalf("deploy failed: %+v", result)
	}
	if !commandContains(remote.commands, "docker start") {
		t.Fatalf("a container left in created was not started: %v", remote.commands)
	}
	if state := remote.containers["shampoore-server"]; state != containerStateRunning {
		t.Fatalf("container state = %q, want running", state)
	}
}

func TestDeployNodeFailsWhenContainerNeverRuns(t *testing.T) {
	shortenContainerWait(t)
	relay, exit, route := exitFixture()
	store := &fakeStore{nodes: []panelstore.Node{relay, exit}, routes: []panelstore.Route{route}}
	remote := &fakeRemote{failOnce: map[string]bool{}}
	remote.seedContainers(map[string]string{
		"shampoore-server": containerStateCreated,
		"shampoore-caddy":  containerStateRunning,
	})
	remote.leftCreated = map[string]bool{"shampoore-server": true}

	p := New(store, Options{
		PanelURL:    "https://panel.example.com",
		LocalBinDir: writeFakeBinaries(t),
		Dial:        func(context.Context, panelstore.Node) (Remote, error) { return remote, nil },
	})
	result, err := p.DeployNode(context.Background(), exit)
	if err == nil {
		t.Fatal("deploy must fail when a container never reaches running")
	}
	if result == nil || result.Success {
		t.Fatalf("result = %+v, want success=false", result)
	}
	if !strings.Contains(err.Error(), "shampoore-server") {
		t.Fatalf("error = %v, want the stuck container name", err)
	}
	if !commandContains(remote.commands, "docker start") {
		t.Fatalf("the created container was not started: %v", remote.commands)
	}
}

func TestSetNodeRunningVerifiesContainers(t *testing.T) {
	shortenContainerWait(t)
	remote := &fakeRemote{failOnce: map[string]bool{}}
	remote.seedContainers(map[string]string{"shampoore-server": containerStateCreated})

	p := New(&fakeStore{}, Options{
		Dial: func(context.Context, panelstore.Node) (Remote, error) { return remote, nil },
	})
	node := panelstore.Node{ID: 2, Name: "exit", SSHHost: "198.51.100.2", SSHUser: "root", SSHPort: 22}

	res, err := p.SetNodeRunning(context.Background(), node, true)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if !res.Success || !res.Running {
		t.Fatalf("result = %+v", res)
	}
	if !commandContains(remote.commands, "docker start") {
		t.Fatalf("start did not run the created container: %v", remote.commands)
	}
	if commandContains(remote.commands, "docker inspect") == false {
		t.Fatalf("start never inspected the containers: %v", remote.commands)
	}

	remote.commands = nil
	remote.containers["shampoore-server"] = "exited"
	if _, err := p.SetNodeRunning(context.Background(), node, false); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if commandContains(remote.commands, "docker start") {
		t.Fatalf("stop started a container: %v", remote.commands)
	}
}

func TestSetNodeRunningFailsWhenContainerStaysCreated(t *testing.T) {
	shortenContainerWait(t)
	remote := &fakeRemote{failOnce: map[string]bool{}}
	remote.seedContainers(map[string]string{"shampoore-server": containerStateCreated})
	remote.leftCreated = map[string]bool{"shampoore-server": true}

	p := New(&fakeStore{}, Options{
		Dial: func(context.Context, panelstore.Node) (Remote, error) { return remote, nil },
	})
	node := panelstore.Node{ID: 3, Name: "exit", SSHHost: "198.51.100.3", SSHUser: "root", SSHPort: 22}

	res, err := p.SetNodeRunning(context.Background(), node, true)
	if err == nil {
		t.Fatal("start must fail when the container never reaches running")
	}
	if res == nil || res.Success {
		t.Fatalf("result = %+v, want success=false", res)
	}
	if !strings.Contains(err.Error(), "shampoore-server") {
		t.Fatalf("error = %v, want the container name", err)
	}
}

func TestParseContainerStatesCarriesHealth(t *testing.T) {
	states := parseContainerStates("/shampoore-caddy running starting\n/shampoore-server running -")
	if len(states) != 2 {
		t.Fatalf("states = %+v", states)
	}
	if states[0].Health != "starting" {
		t.Fatalf("health = %q, want starting", states[0].Health)
	}
	if !states[0].running() || states[1].ready() == false {
		t.Fatalf("running() must ignore health: %+v", states)
	}
	if states[0].ready() {
		t.Fatal("a container still starting its healthcheck is not ready")
	}
	if !states[1].ready() {
		t.Fatal("a container without a healthcheck is ready once running")
	}
}

func TestContainersReadyRequiresHealthcheck(t *testing.T) {
	if containersReady([]containerState{{Name: "caddy", State: "running", Health: "starting"}}) {
		t.Fatal("starting health was accepted as ready")
	}
	if !containersReady([]containerState{{Name: "caddy", State: "running", Health: "healthy"}}) {
		t.Fatal("healthy was rejected")
	}
	if !containersReady([]containerState{{Name: "relay", State: "running", Health: "-"}}) {
		t.Fatal("an unchecked container was rejected")
	}
	if containersReady(nil) {
		t.Fatal("an empty container list counted as ready")
	}
	if containersReady([]containerState{{Name: "caddy", State: "running", Health: "unhealthy"}}) {
		t.Fatal("unhealthy was accepted")
	}
}
