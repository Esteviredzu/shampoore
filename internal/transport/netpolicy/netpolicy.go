package netpolicy

import (
	"encoding/binary"
	"math/rand/v2"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
)

const (
	HandshakeTimeoutBase = 12 * time.Second

	HandshakeTimeoutJitter = 3 * time.Second

	HandshakeFirstRetry = 3 * time.Second

	NetworkChangeMinGap = 2 * time.Second

	RecentDataWindow = 10 * time.Second

	QuietLinkFloor = 90 * time.Second
)

func HandshakeBackoff(streak int) time.Duration {
	if streak <= 1 {
		return HandshakeFirstRetry
	}
	if HandshakeTimeoutJitter <= 0 {
		return HandshakeTimeoutBase
	}
	return HandshakeTimeoutBase + time.Duration(rand.Int64N(int64(HandshakeTimeoutJitter)))
}

func Debounced(lastChange, now int64) bool {
	return lastChange != 0 && now-lastChange < int64(NetworkChangeMinGap)
}

func Busy(lastData, now int64) bool {
	return lastData != 0 && now-lastData < int64(RecentDataWindow)
}

func IdleInterval(active, idleInterval, deepInterval time.Duration) time.Duration {
	switch idle.CurrentState() {
	case idle.Idle:
		if idleInterval > active {
			return idleInterval
		}
	case idle.DeepIdle:
		if deepInterval > active {
			return deepInterval
		}
	}
	return active
}

func FillRandom(b []byte) {
	for len(b) >= 8 {
		binary.LittleEndian.PutUint64(b, rand.Uint64())
		b = b[8:]
	}
	if len(b) == 0 {
		return
	}
	v := rand.Uint64()
	for i := range b {
		b[i] = byte(v)
		v >>= 8
	}
}
