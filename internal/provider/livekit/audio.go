package livekit

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	"github.com/pion/webrtc/v4/pkg/media"

	"github.com/Esteviredzu/shampoore/internal/logging"
)

const (
	opusFrameDuration = 20 * time.Millisecond

	opusSilenceSamples = 960
)

type audioTrack struct {
	local  *lksdk.LocalParticipant
	track  *lksdk.LocalTrack
	pub    *lksdk.LocalTrackPublication
	logger logging.ContextLogger

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}

	enabled bool
}

func newAudioTrack(logger logging.ContextLogger) *audioTrack {
	return &audioTrack{logger: logger}
}

func (a *audioTrack) attach(parent context.Context, local *lksdk.LocalParticipant) {
	if a == nil || local == nil {
		return
	}
	a.mu.Lock()
	if a.enabled {
		a.mu.Unlock()
		return
	}
	a.enabled = true
	a.mu.Unlock()

	track, err := lksdk.NewLocalSampleTrack(webrtc.RTPCodecCapability{
		MimeType:  webrtc.MimeTypeOpus,
		ClockRate: 48000,
		Channels:  2,
	})
	if err != nil {
		a.logf("livekit: audio track: %v", err)
		return
	}
	pub, err := local.PublishTrack(track, &lksdk.TrackPublicationOptions{
		Name:   "microphone",
		Source: livekit.TrackSource_MICROPHONE,
	})
	if err != nil {
		a.logf("livekit: publish audio track: %v", err)
		return
	}

	ctx, cancel := context.WithCancel(parent)
	a.mu.Lock()
	a.local, a.track, a.pub = local, track, pub
	a.cancel, a.done = cancel, make(chan struct{})
	done := a.done
	a.mu.Unlock()

	go a.run(ctx, done)
}

func (a *audioTrack) detach() {
	if a == nil {
		return
	}
	a.mu.Lock()
	cancel, done := a.cancel, a.done
	track, pub := a.track, a.pub
	a.local, a.track, a.pub = nil, nil, nil
	a.cancel, a.done = nil, nil
	a.enabled = false
	a.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	if pub != nil {
		pub.CloseTrack()
	}
	if track != nil {
		_ = track.Close()
	}
}

func (a *audioTrack) run(ctx context.Context, done chan struct{}) {
	defer close(done)

	ticker := time.NewTicker(opusFrameDuration)
	defer ticker.Stop()

	silence := make([]byte, opusSilenceSamples*2)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		a.mu.Lock()
		track := a.track
		a.mu.Unlock()
		if track == nil {
			return
		}
		if err := track.WriteSample(media.Sample{Data: silence, Duration: opusFrameDuration}, nil); err != nil {
			if ctx.Err() != nil {
				return
			}
			a.logf("livekit: write audio sample: %v", err)
			return
		}
	}
}

func (a *audioTrack) logf(format string, args ...any) {
	if a == nil || a.logger == nil {
		return
	}
	a.logger.Warn(fmt.Sprintf(format, args...))
}
