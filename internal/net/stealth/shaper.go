package stealth

import (
	"crypto/rand"
	"encoding/binary"
	"math"
	mrand "math/rand/v2"
)

type SizeProfile struct {
	MinBytes        int
	MaxBytes        int
	SmallPadMax     int
	LargePadMax     int
	SplitMin        int
	SplitMax        int
	TargetMeanBytes int
}

type PacketShaper struct{ profile SizeProfile }

func NewPacketShaper(profile SizeProfile) *PacketShaper {
	if profile.MinBytes < 0 {
		profile.MinBytes = 0
	}
	if profile.MaxBytes > 0 && profile.MaxBytes < profile.MinBytes {
		profile.MaxBytes = profile.MinBytes
	}
	if profile.SmallPadMax <= 0 {
		profile.SmallPadMax = 96
	}
	if profile.LargePadMax <= 0 {
		profile.LargePadMax = 256
	}
	if profile.SplitMin <= 0 {
		profile.SplitMin = 1024
	}
	if profile.SplitMax < profile.SplitMin {
		profile.SplitMax = profile.SplitMin
	}
	if profile.TargetMeanBytes <= 0 {
		profile.TargetMeanBytes = profile.SplitMin
	}
	return &PacketShaper{profile: profile}
}

func (p *PacketShaper) PadLen(payloadLen int) int {
	if p == nil || payloadLen < 0 {
		return 0
	}
	limit := p.profile.SmallPadMax
	if payloadLen >= p.profile.TargetMeanBytes {
		limit = p.profile.LargePadMax
	}
	if limit <= 0 {
		return 0
	}

	pad := int(math.Round((mrand.Float64() + mrand.Float64() + mrand.Float64()) / 3 * float64(limit)))
	if p.profile.MinBytes > 0 && payloadLen < p.profile.MinBytes {
		floorPad := p.profile.MinBytes - payloadLen
		if pad < floorPad {
			pad = floorPad
		}
	}
	if p.profile.MaxBytes > 0 && payloadLen+pad > p.profile.MaxBytes {
		pad = p.profile.MaxBytes - payloadLen
		if pad < 0 {
			return 0
		}
	}
	return pad
}

func (p *PacketShaper) PadFrame(frame []byte) []byte {
	if p == nil {
		return append([]byte(nil), frame...)
	}
	pad := p.PadLen(len(frame))
	out := make([]byte, len(frame)+pad)
	copy(out, frame)
	if pad > 0 {
		if _, err := rand.Read(out[len(frame):]); err != nil {
			for i := len(frame); i < len(out); i++ {
				out[i] = byte(mrand.Uint32())
			}
		}
	}
	return out
}

func (p *PacketShaper) NextSplitLimit() int {
	if p == nil {
		return 0
	}
	min, max := p.profile.SplitMin, p.profile.SplitMax
	if max <= min {
		return min
	}
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err == nil {
		return min + int(binary.BigEndian.Uint64(raw[:])%uint64(max-min+1))
	}
	return min + mrand.IntN(max-min+1)
}
