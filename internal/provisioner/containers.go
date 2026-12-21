package provisioner

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/capability"
)

const (
	containerStateCreated = "created"
	containerStateRunning = "running"

	containerInspectFormat = "{{.Name}} {{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{else}}-{{end}}"
	shampooreComposeFile   = "/opt/shampoore/docker-compose.yml"
)

var (
	containerWaitAttempts = 15
	containerWaitInterval = 500 * time.Millisecond
)

type containerState struct {
	Name   string
	State  string
	Health string
}

func (c containerState) running() bool { return strings.EqualFold(c.State, containerStateRunning) }

func (c containerState) ready() bool {
	if !c.running() {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(c.Health)) {
	case "", "-", "none":
		return true
	case "healthy":
		return true
	default:

		return false
	}
}

func parseContainerStates(out string) []containerState {
	var states []containerState
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		name := strings.TrimPrefix(fields[0], "/")
		state := fields[1]
		if name == "" || state == "" {
			continue
		}
		health := ""
		if len(fields) >= 3 {
			health = fields[2]
		}
		states = append(states, containerState{Name: name, State: state, Health: health})
	}
	return states
}

func composeContainerIDsCommand(compose string) string {

	if strings.Contains(compose, "docker-compose") {
		return compose + " -f " + shampooreComposeFile + " ps -q"
	}
	return compose + " -f " + shampooreComposeFile + " ps -a -q"
}

func inspectContainersCommand(sudo string, ids []string) string {
	quoted := make([]string, 0, len(ids))
	for _, id := range ids {
		quoted = append(quoted, capability.ShellQuote(id))
	}
	return sudo + "docker inspect --format " + capability.ShellQuote(containerInspectFormat) + " " + strings.Join(quoted, " ")
}

func startContainerCommand(sudo, name string) string {
	return sudo + "docker start " + capability.ShellQuote(name)
}

func inspectContainers(ctx context.Context, remote Remote, sudo, compose string) ([]containerState, string, error) {
	idsOut, err := remote.Run(ctx, composeContainerIDsCommand(compose))
	if err != nil {
		return nil, idsOut, fmt.Errorf("list containers: %w", err)
	}
	ids := strings.Fields(idsOut)
	if len(ids) == 0 {
		return nil, strings.TrimSpace(idsOut), nil
	}
	cmd := inspectContainersCommand(sudo, ids)
	out, err := remote.Run(ctx, cmd)
	if err != nil {
		return nil, out, fmt.Errorf("inspect containers: %w", err)
	}
	states := parseContainerStates(out)
	if len(states) == 0 {
		return nil, out, fmt.Errorf("inspect containers: docker reported %d container(s) but no state", len(ids))
	}
	return states, out, nil
}

func (p *Provisioner) ensureContainersRunning(
	ctx context.Context,
	remote Remote,
	sudo, compose string,
	addStep func(Step),
) error {
	states, out, err := inspectContainers(ctx, remote, sudo, compose)
	addStep(Step{Name: "inspect containers", Command: composeContainerIDsCommand(compose), Output: strings.TrimSpace(out), Error: errString(err)})
	if err != nil {
		return err
	}
	if len(states) == 0 {
		return nil
	}

	for _, state := range states {
		if !strings.EqualFold(state.State, containerStateCreated) {
			continue
		}
		cmd := startContainerCommand(sudo, state.Name)
		startOut, startErr := remote.Run(ctx, cmd)
		addStep(Step{Name: "start container", Command: cmd, Output: strings.TrimSpace(startOut), Error: errString(startErr)})
		if startErr != nil {
			return fmt.Errorf("container %s stayed in %q and could not be started: %w",
				state.Name, containerStateCreated, startErr)
		}
	}

	last := states
	for attempt := 0; attempt < containerWaitAttempts; attempt++ {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		if containersReady(last) {
			return nil
		}
		if attempt == containerWaitAttempts-1 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(containerWaitInterval):
		}
		current, _, err := inspectContainers(ctx, remote, sudo, compose)
		if err != nil {
			return err
		}
		if len(current) == 0 {
			current = last
		}
		last = current
	}

	failed := make([]string, 0, len(last))
	for _, state := range last {
		if !state.ready() {
			if state.running() && state.Health != "" && state.Health != "-" {
				failed = append(failed, fmt.Sprintf("%s=%s/%s", state.Name, state.State, state.Health))
				continue
			}
			failed = append(failed, fmt.Sprintf("%s=%s", state.Name, state.State))
		}
	}
	if len(failed) == 0 {
		return nil
	}
	return fmt.Errorf("containers did not become ready: %s (waited %s after compose up)",
		strings.Join(failed, ", "),
		time.Duration(containerWaitAttempts)*containerWaitInterval)
}

func containersRunning(states []containerState) bool {
	for _, state := range states {
		if !state.running() {
			return false
		}
	}
	return true
}

func containersReady(states []containerState) bool {
	if len(states) == 0 {
		return false
	}
	for _, state := range states {
		if !state.ready() {
			return false
		}
	}
	return true
}
