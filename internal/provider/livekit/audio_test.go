package livekit

import (
	"context"
	"testing"
	"time"
)

func TestAudioTrackIsInertWithoutAParticipant(t *testing.T) {
	track := newAudioTrack(nopLogger{})
	track.attach(context.Background(), nil)
	if track.enabled {
		t.Fatal("a track was published without a local participant")
	}

	track.detach()
}

func TestAudioTrackConstantsMatchOpusCadence(t *testing.T) {
	if opusFrameDuration != 20*time.Millisecond {
		t.Fatalf("opus frame duration = %s, want 20ms", opusFrameDuration)
	}

	const wantSamples = 960
	if opusSilenceSamples != wantSamples {
		t.Fatalf("silence samples = %d, want %d", opusSilenceSamples, wantSamples)
	}
}

func TestConfigDefaultsToAudioAndChatTopic(t *testing.T) {
	cfg := Config{SignalURL: "wss://example.test", APIKey: "k", APISecret: "s", Room: "room"}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if !cfg.audioTrackEnabled() {
		t.Fatal("the microphone track is disabled by default")
	}
	if cfg.DataTopic != defaultDataTopic {
		t.Fatalf("data topic = %q, want %q", cfg.DataTopic, defaultDataTopic)
	}
	if defaultDataTopic != "chat" {
		t.Fatalf("default data topic = %q, want the neutral %q", defaultDataTopic, "chat")
	}
}

func TestConfigCanDisableTheTrack(t *testing.T) {
	off := false
	cfg := Config{SignalURL: "wss://example.test", APIKey: "k", APISecret: "s", Room: "room", AudioTrack: &off}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if cfg.audioTrackEnabled() {
		t.Fatal("an explicit false did not disable the microphone track")
	}
}

func TestIncomingHeartbeatKeepsTheLegacyMarker(t *testing.T) {
	p := newPipe(nil, "chat", "")
	defer func() { _ = p.Stop(context.Background()) }()

	p.PushIncoming([]byte("LKHB\x00\x01"), "peer")
	if got := len(p.recvCh); got != 0 {
		t.Fatalf("legacy heartbeat reached the queue: %d", got)
	}
	p.PushIncoming([]byte(`{"t":"presence"}`), "peer")
	if got := len(p.recvCh); got != 0 {
		t.Fatalf("presence ping reached the queue: %d", got)
	}
}
