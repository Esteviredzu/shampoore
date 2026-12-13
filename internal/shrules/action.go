package shrules

type Action string

const (
	ActionBypass Action = "bypass"

	ActionBlock Action = "block"

	ActionProxy Action = "proxy"
)

func (a Action) Valid() bool {
	switch a {
	case ActionBypass, ActionBlock, ActionProxy:
		return true
	}
	return false
}

func ParseAction(s string) (Action, bool) {
	a := Action(s)
	if !a.Valid() {
		return "", false
	}
	return a, true
}

func DefaultActionForRole(role string) Action {
	if role == "server" || role == "exit" {
		return ActionBypass
	}
	return ActionProxy
}
