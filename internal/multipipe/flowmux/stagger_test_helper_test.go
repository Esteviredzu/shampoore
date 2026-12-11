package flowmux

import "github.com/Esteviredzu/shampoore/internal/multipipe/stagger"

func init() {
	stagger.Step = 0
	stagger.JitterMin = 0
	stagger.JitterMax = 0
}
