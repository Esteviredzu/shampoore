package manager

import (
	"context"
	"testing"
	"time"

	"github.com/Esteviredzu/shampoore/internal/logging"
)

func newSupervisorTestEntry(name string, gen uint64) *ManagedEntry {
	return &ManagedEntry{
		Name:       name,
		status:     StatusRunning,
		startedAt:  time.Now(),
		generation: gen,
	}
}

func TestSuperviseEntryRestartsDeadSession(t *testing.T) {
	prev := sessionRestartBackoff
	sessionRestartBackoff = []time.Duration{time.Millisecond}
	t.Cleanup(func() { sessionRestartBackoff = prev })

	m := New("", logging.New("manager-test", false), nil, false)
	m.SetStartAll(true)
	m.ctx = context.Background()

	const gen = uint64(7)
	me := newSupervisorTestEntry("cfg", gen)
	done := make(chan struct{})
	m.superviseEntry(me, gen, done)
	close(done)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		me.mu.Lock()
		generation := me.generation
		restarts := me.restarts
		me.mu.Unlock()
		if generation >= gen+2 && restarts == 1 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	me.mu.Lock()
	generation := me.generation
	restarts := me.restarts
	me.mu.Unlock()
	t.Fatalf("entry was not restarted: generation=%d restarts=%d", generation, restarts)
}

func TestSuperviseEntryGivesUpAfterBudget(t *testing.T) {
	prev := sessionRestartBackoff
	sessionRestartBackoff = []time.Duration{time.Millisecond}
	t.Cleanup(func() { sessionRestartBackoff = prev })

	m := New("", logging.New("manager-test", false), nil, false)
	m.SetStartAll(true)
	m.ctx = context.Background()

	const gen = uint64(3)
	me := newSupervisorTestEntry("cfg", gen)
	me.restarts = len(sessionRestartBackoff)
	done := make(chan struct{})
	m.superviseEntry(me, gen, done)
	close(done)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		me.mu.Lock()
		status := me.status
		generation := me.generation
		me.mu.Unlock()
		if status == StatusError {
			if generation != gen {
				t.Fatalf("entry restarted after exhausting the budget: generation=%d", generation)
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("entry was not marked as failed after exhausting the restart budget")
}
