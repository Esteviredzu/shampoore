package status

import (
	"fmt"
	"strings"
	"time"
)

const (
	ModeBond    = "bond"
	ModeFlowMux = "flowmux"
	ModeSingle  = "single"
	ModeStopped = "stopped"
)

const (
	StatePending = "pending"

	StateConnecting = "connecting"

	StateReady = "ready"

	StateDead = "dead"

	StateDegraded = "degraded"
)

var StateCodes = map[string]int32{
	StateReady:      0,
	StatePending:    1,
	StateConnecting: 2,
	StateDegraded:   3,
	StateDead:       4,
}

var StateNames = [...]string{
	StateReady,
	StatePending,
	StateConnecting,
	StateDegraded,
	StateDead,
}

type Subflow struct {
	Name      string `json:"name"`
	Engine    string `json:"engine,omitempty"`
	State     string `json:"state"`
	RTTMs     int64  `json:"rtt_ms"`
	TxBps     int64  `json:"tx_bps"`
	RxBps     int64  `json:"rx_bps"`
	TxBytes   int64  `json:"tx_bytes"`
	RxBytes   int64  `json:"rx_bytes"`
	LastError string `json:"last_error"`

	IdleMs int64 `json:"idle_ms,omitempty"`
}

func IdleMsSince(last time.Time, now time.Time) int64 {
	if last.IsZero() || now.Before(last) {
		return 0
	}
	return now.Sub(last).Milliseconds()
}

type Snapshot struct {
	Mode     string    `json:"mode"`
	Subflows []Subflow `json:"subflows"`
}

type Reporter interface {
	MultipipeStatus() Snapshot
}

func New(mode string) Snapshot {
	return Snapshot{Mode: mode, Subflows: []Subflow{}}
}

func Canonical(name string) string {
	name = strings.TrimSpace(name)
	i := strings.IndexByte(name, '-')
	if i <= 0 || i == len(name)-1 {
		return name
	}
	for _, r := range name[:i] {
		if r < '0' || r > '9' {
			return name
		}
	}
	return name[i+1:]
}

func CleanName(name string) string {
	return Canonical(name)
}

func Label(index int, kind string) string {
	return fmt.Sprintf("%d-%s", index, strings.TrimSpace(kind))
}

func DisplayNames(labels []string) []string {
	out := make([]string, len(labels))
	counts := make(map[string]int, len(labels))
	for i, label := range labels {
		kind := Canonical(label)
		counts[kind]++
		if n := counts[kind]; n > 1 {
			out[i] = fmt.Sprintf("%s#%d", kind, n)
			continue
		}
		out[i] = kind
	}
	return out
}
