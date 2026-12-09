package multipipe

import "github.com/Esteviredzu/shampoore/internal/app"

var strategyIDs = []string{"bond", "flowmux"}

func Strategies() []app.MultiStrategy {
	out := make([]app.MultiStrategy, 0, len(strategyIDs))
	for _, id := range strategyIDs {
		out = append(out, app.MultiStrategy{ID: id, Label: id})
	}
	return out
}

func StrategyIDs() []string {
	return append([]string(nil), strategyIDs...)
}

func DefaultStrategy() string { return strategyIDs[0] }

func strategyKnown(strategy string) bool {
	if strategy == "" {
		return true
	}
	for _, id := range strategyIDs {
		if id == strategy {
			return true
		}
	}
	return false
}

func strategyOrFallback(strategy string) string {
	if strategy == "" {
		return DefaultStrategy()
	}
	return strategy
}
