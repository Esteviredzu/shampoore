package jellyfin

import (
	"net/http"

	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/transport/engine/shttps/mimic"
)

const stubPage = `<!DOCTYPE html>
<html lang="en">
<head><meta charset="utf-8"><title>Jellyfin</title></head>
<body><div id="reactRoot">Jellyfin Server</div></body>
</html>
`

const itemStub = `{"Name":"Example Feature","ServerId":"6d4b1f1e9f3a4f0d8b6c2a5e7f1d3c9b","Id":"00000000000000000000000000000000","DateCreated":"2024-04-11T19:32:11.0000000Z","Container":"mkv","SortName":"Example Feature","PremiereDate":"2021-06-04T00:00:00.0000000Z","RunTimeTicks":70200000000,"ProductionYear":2021,"IsHD":true,"Video3DFormat":null,"OfficialRating":"PG-13","CommunityRating":7.4,"CriticRating":81,"IndexNumber":1,"ParentIndexNumber":1,"Genres":["Action","Adventure","Science Fiction"],"Tags":["atmos","hdr10"],"MediaSources":[{"Protocol":"File","Id":"00000000000000000000000000000000","Path":"/media/movies/Example Feature (2021)/Example Feature.mkv","Type":"Default","Container":"mkv","Size":4873938291,"Name":"Example Feature","IsRemote":false,"RunTimeTicks":70200000000,"SupportsTranscoding":true,"SupportsDirectStream":true,"SupportsDirectPlay":true,"MediaStreams":[{"Type":"Video","Codec":"hevc","Profile":"Main 10","Width":3840,"Height":2160,"BitRate":18432111,"VideoRange":"HDR","IsDefault":true,"Index":0},{"Type":"Audio","Codec":"eac3","Channels":6,"BitRate":768000,"Language":"eng","IsDefault":true,"Index":1},{"Type":"Subtitle","Codec":"subrip","Language":"eng","IsDefault":false,"Index":2}],"Formats":[],"Bitrate":19200111,"RequiredHttpHeaders":{},"DefaultAudioStreamIndex":1,"DefaultSubtitleStreamIndex":2}],"MediaStreams":[{"Type":"Video","Codec":"hevc","Index":0},{"Type":"Audio","Codec":"eac3","Index":1}],"ImageTags":{"Primary":"8dd0b1a1c1f1d7e6b1f2c3d4e5f60718"},"BackdropImageTags":["9ab0b1a1c1f1d7e6b1f2c3d4e5f60718"],"UserData":{"PlaybackPositionTicks":0,"PlayCount":0,"IsFavorite":false,"Played":false},"Chapters":[],"People":[{"Name":"Example Director","Id":"1a2b3c4d5e6f708192a3b4c5d6e7f809","Role":"Director","Type":"Director"}],"Overview":"An example feature used as a shaped metadata response.","Taglines":["Some tagline"]}`

const introsStub = `{"Items":[],"TotalRecordCount":0,"StartIndex":0}`

const endpointStub = `{"IsLocal":false,"IsInNetwork":true,"LastActivityDate":"2025-01-04T11:12:13.0000000Z"}`

const playbackInfoStub = `{"MediaSources":[{"Protocol":"File","Id":"00000000000000000000000000000000","Path":"/media/movies/Example Feature (2021)/Example Feature.mkv","Type":"Default","Container":"mkv","Size":4873938291,"Name":"Example Feature","IsRemote":false,"RunTimeTicks":70200000000,"SupportsTranscoding":true,"SupportsDirectStream":true,"SupportsDirectPlay":true,"MediaStreams":[{"Type":"Video","Codec":"hevc","Width":3840,"Height":2160,"BitRate":18432111,"Index":0},{"Type":"Audio","Codec":"eac3","Channels":6,"BitRate":768000,"Index":1}],"Formats":[],"Bitrate":19200111,"RequiredHttpHeaders":{},"DirectStreamUrl":"/videos/00000000000000000000000000000000/stream.mp4?Static=true\u0026mediaSourceId=00000000000000000000000000000000","TranscodingUrl":"/videos/00000000000000000000000000000000/stream.mp4?Static=false\u0026mediaSourceId=00000000000000000000000000000000\u0026VideoCodec=h264\u0026AudioCodec=aac\u0026MaxStreamingBitrate=140000000"}],"PlaySessionId":"00000000000000000000000000000000"}`

const syncPlayStub = `[{"GroupId":"00000000-0000-0000-0000-000000000000","GroupName":"Example","State":"Idle","Participants":[]}]`

func newFallbackHandler(upstream string, logger logging.ContextLogger) http.Handler {
	return mimic.ProxyHandler(upstream, logger, stubHandler())
}

func stubHandler() http.Handler {
	return mimic.PatternStubHandler(
		map[string]mimic.StubResponse{
			"/System/Info/Public": mimic.JSONStub(`{"ServerName":"Media Server","Version":"10.9.11","ProductName":"Jellyfin Server","OperatingSystem":"Linux","Id":"6d4b1f1e9f3a4f0d8b6c2a5e7f1d3c9b"}`),
			"/System/Endpoint":    mimic.JSONStub(endpointStub),
			"/SyncPlay/List":      mimic.JSONStub(syncPlayStub),
			"/":                   mimic.HTMLStub(stubPage),
			"/web":                mimic.HTMLStub(stubPage),
			"/web/index.html":     mimic.HTMLStub(stubPage),
		},
		[]mimic.PatternStub{
			{Pattern: "/Users/*/Items/*", Method: http.MethodGet, Stub: mimic.JSONStub(itemStub)},
			{Pattern: "/Users/*/Items/*/Intros", Method: http.MethodGet, Stub: mimic.JSONStub(introsStub)},
			{Pattern: "/Items/*/PlaybackInfo", Method: http.MethodPost, Stub: mimic.JSONStub(playbackInfoStub)},
		},
	)
}
