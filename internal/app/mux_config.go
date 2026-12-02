package app

type MuxConfig struct {
	FlushMs        int
	FlushJitterMs  int
	FlushThreshold int

	UserID     string
	ExitNodeID string
}
