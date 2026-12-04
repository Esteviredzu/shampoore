package relay

import (
	"math/rand/v2"

	"github.com/Esteviredzu/shampoore/internal/wsshape"
)

type Feed struct{}

type FeedOptions struct{}

func NewFeed(FeedOptions) *Feed {
	return &Feed{}
}

func (f *Feed) Frames(shape wsshape.Config) [][]byte {
	count := shape.Decoy.BurstFrames
	if count <= 0 {
		count = 1
	}
	out := make([][]byte, 0, count)
	for i := 0; i < count; i++ {
		out = append(out, f.frame(shape))
	}
	return out
}

func (f *Feed) frame(shape wsshape.Config) []byte {
	minimum := shape.Decoy.UplinkMinBytes
	maximum := shape.Decoy.UplinkMaxBytes
	if minimum <= 0 {
		minimum = 1
	}
	if maximum < minimum {
		maximum = minimum
	}
	size := minimum
	if maximum > minimum {
		size = minimum + rand.IntN(maximum-minimum+1)
	}
	payload := make([]byte, size)
	fillOpaque(payload)
	return wsshape.PadPayload(payload, shape.Padding)
}

func fillOpaque(p []byte) {
	for len(p) >= 8 {
		v := rand.Uint64()
		for i := 0; i < 8; i++ {
			p[i] = byte(v)
			v >>= 8
		}
		p = p[8:]
	}
	if len(p) > 0 {
		v := rand.Uint64()
		for i := range p {
			p[i] = byte(v)
			v >>= 8
		}
	}
}
