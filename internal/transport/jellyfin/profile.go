package jellyfin

import (
	"net/http"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/httpstream"
)

const (
	sessionHeader = "X-Emby-Token"

	jellyfinAccept = "video/webm,video/ogg,video/*;q=0.9,application/ogg;q=0.7,audio/*;q=0.6,*/*;q=0.5"

	progressBody = `{"VolumeLevel":100,"IsMuted":false,"IsPaused":false,"RepeatMode":"RepeatNone","ShuffleMode":"Sorted","MaxStreamingBitrate":140000000,"PositionTicks":124500000,"PlaybackStartTimeTicks":17955127284230000,"PlayMethod":"DirectPlay","PlaySessionId":"{{PAYLOAD_B64}}"}`

	mediaSizeMin = 1400 << 20
	mediaSizeMax = 2662 << 20

	mediaChunkSmallMin = 40 << 10
	mediaChunkSmallMax = 48 << 10
	mediaChunkLargeMin = 900 << 10
	mediaChunkLargeMax = 1200 << 10
	mediaChunkHugeMin  = 8 << 20
	mediaChunkHugeMax  = 16 << 20

	mediaRangeGapMin = 3 * time.Millisecond
	mediaRangeGapMax = 40 * time.Millisecond

	uplinkPadMin = 96
	uplinkPadMax = 900

	maxPlausibleUplinkBody = 6 << 10

	jellyfinUplinkAttemptTimeout = 4 * time.Second

	jellyfinReorderTimeout = 16 * time.Second
)

func mediaClientHeader(device string, deviceID string) string {
	device = strings.TrimSpace(device)
	if device == "" {
		device = "Chrome"
	}
	return `MediaBrowser Client="Jellyfin%20Web", Device="` + device + `", DeviceId="` + deviceID + `", Version="12.4.0"`
}

func defaultProfile() httpstream.MimicProfile {
	return httpstream.MimicProfile{
		Name:         "jellyfin",
		DownlinkMode: httpstream.DownlinkStream,
		DownlinkSpecs: []httpstream.RequestSpec{{
			Method: http.MethodGet,

			Paths: []string{"/Videos/{item}/stream.mp4"},
			Query: map[string][]string{
				"Static":        {"true"},
				"mediaSourceId": {"{item}"},
				"deviceId":      {"{device}"},
				"Tag":           {"{tag}"},
			},
			Headers: map[string]string{
				"Accept": jellyfinAccept,
				"Range":  "bytes={offset}-{end}",

				"Authorization": mediaClientHeader("{browser}", "{device}"),
			},
		}},
		UplinkSpecs: []httpstream.RequestSpec{{
			Method:       http.MethodPost,
			Paths:        []string{"/Sessions/Playing/Progress", "/Sessions/Playing"},
			ContentType:  "application/json",
			BodyTemplate: progressBody,
			PayloadField: "PlaySessionId",
			Headers: map[string]string{
				"Accept":        "*/*",
				"Authorization": mediaClientHeader("{browser}", "{device}"),
			},
		}},
		SessionPlacement: httpstream.SessionPlacement{

			Mode:     httpstream.PlaceMediaBrowser,
			Name:     sessionHeader,
			Template: mediaClientHeader("{browser}", "{device}"),
		},

		CursorPlacement:     httpstream.CursorNone,
		MaxStreamBytes:      288 << 20,
		MaxStreamDuration:   36 * time.Minute,
		DownlinkReplayBytes: 16 << 20,
		AckInterval:         500 * time.Millisecond,
		MaxUplinkInflight:   2,
		Padding:             httpstream.Padding{MinPad: 64, MaxPad: 512},
		UplinkBatchWindow:   15 * time.Millisecond,
		MaxUplinkBatchBytes: 32 << 10,
		RangeChunks: []httpstream.RangeChunk{
			{Min: mediaChunkSmallMin, Max: mediaChunkSmallMax, Weight: 5},
			{Min: mediaChunkLargeMin, Max: mediaChunkLargeMax, Weight: 3},
			{Min: mediaChunkHugeMin, Max: mediaChunkHugeMax, Weight: 1},
		},
		RangeTotalMin:      mediaSizeMin,
		RangeTotalMax:      mediaSizeMax,
		RangeGapMin:        mediaRangeGapMin,
		RangeGapMax:        mediaRangeGapMax,
		StreamContentType:  "video/mp4",
		StreamCacheControl: "no-cache",
		UplinkResponse: httpstream.UplinkResponse{
			Status: http.StatusNoContent,
		},
		ForceHeaders: map[string]string{

			"Server": "Kestrel",
		},
		UplinkPadMin:           uplinkPadMin,
		UplinkPadMax:           uplinkPadMax,
		MaxPlausibleUplinkBody: maxPlausibleUplinkBody,

		UplinkPipelining: true,

		ReorderTimeout:       jellyfinReorderTimeout,
		UplinkAttemptTimeout: jellyfinUplinkAttemptTimeout,
		NackHeader:           "X-Request-Missing",
		DecoyRequests:        startupRequests(),
	}
}

func startupRequests() []httpstream.DecoySpec {
	headers := map[string]string{
		"Accept":        "application/json",
		"Authorization": mediaClientHeader("{browser}", "{device}"),
	}
	return []httpstream.DecoySpec{
		{
			Method:      http.MethodGet,
			Paths:       []string{"/Users/{user}/Items/{item}"},
			Query:       map[string][]string{"Fields": {"Overview,Genres,MediaSources"}},
			Headers:     headers,
			Once:        true,
			Delay:       20 * time.Millisecond,
			IntervalMin: 20 * time.Millisecond,
		},
		{
			Method:      http.MethodGet,
			Paths:       []string{"/Users/{user}/Items/{item}/Intros"},
			Headers:     headers,
			Once:        true,
			Delay:       70 * time.Millisecond,
			IntervalMin: 70 * time.Millisecond,
		},
		{
			Method:      http.MethodGet,
			Paths:       []string{"/System/Endpoint"},
			Headers:     headers,
			Once:        true,
			Delay:       120 * time.Millisecond,
			IntervalMin: 120 * time.Millisecond,
		},
		{
			Method:       http.MethodPost,
			Paths:        []string{"/Items/{item}/PlaybackInfo"},
			Query:        map[string][]string{"UserId": {"{user}"}},
			Headers:      headers,
			ContentType:  "application/json",
			BodyTemplate: `{"UserId":"{user}","StartTimeTicks":0,"IsPlayback":true,"AutoOpenLiveStream":true,"MaxStreamingBitrate":140000000,"MediaSourceId":"{item}"}`,
			Once:         true,
			Delay:        170 * time.Millisecond,
			IntervalMin:  170 * time.Millisecond,
		},
		{

			Method:      http.MethodGet,
			Paths:       []string{"/SyncPlay/List"},
			Headers:     headers,
			IntervalMin: 50 * time.Second,
			IntervalMax: 70 * time.Second,
		},
	}
}

func profileFor(utls string) httpstream.MimicProfile {
	profile := defaultProfile()
	profile.UTLSProfile = strings.TrimSpace(utls)
	normalized := profile.Normalize()
	device := deviceNameFor(normalized.UTLSProfile)
	profile.DownlinkSpecs = substituteBrowser(profile.DownlinkSpecs, device)
	profile.UplinkSpecs = substituteBrowser(profile.UplinkSpecs, device)
	profile.SessionPlacement.Template = strings.ReplaceAll(profile.SessionPlacement.Template, "{browser}", device)
	return profile.Normalize()
}

func substituteBrowser(specs []httpstream.RequestSpec, device string) []httpstream.RequestSpec {
	out := make([]httpstream.RequestSpec, len(specs))
	for i, spec := range specs {
		cloned := spec
		if spec.Headers != nil {
			headers := make(map[string]string, len(spec.Headers))
			for key, value := range spec.Headers {
				headers[key] = strings.ReplaceAll(value, "{browser}", device)
			}
			cloned.Headers = headers
		}
		if spec.Query != nil {
			query := make(map[string][]string, len(spec.Query))
			for key, values := range spec.Query {
				replaced := make([]string, len(values))
				for j, value := range values {
					replaced[j] = strings.ReplaceAll(value, "{browser}", device)
				}
				query[key] = replaced
			}
			cloned.Query = query
		}
		out[i] = cloned
	}
	return out
}

func deviceNameFor(profile string) string {
	switch strings.ToLower(strings.TrimSpace(profile)) {
	case "firefox":
		return "Firefox"
	case "safari", "ios":
		return "Safari"
	case "edge":
		return "Edge"
	default:
		return "Chrome"
	}
}
