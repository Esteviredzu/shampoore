package yandex

import "strings"

func SetEndpointsForTest(apiOrigin, wsURL string) (restore func()) {
	prevBoardsOrigin, prevBoardOrigin, prevWS := boardsOrigin, boardOrigin, boardsWSPath
	if origin := strings.TrimSpace(apiOrigin); origin != "" {
		boardsOrigin = origin
		boardOrigin = origin
	}
	if ws := strings.TrimSpace(wsURL); ws != "" {
		boardsWSPath = ws
	}
	return func() {
		boardsOrigin, boardOrigin, boardsWSPath = prevBoardsOrigin, prevBoardOrigin, prevWS
	}
}
