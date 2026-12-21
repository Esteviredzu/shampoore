package livekit

import (
	"context"
	"net"

	"github.com/gorilla/websocket"

	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

func installSignalDialer(session *signalSession) func() {
	if session == nil {
		return func() {}
	}
	setCurrentSignalSession(session)

	previous := websocket.DefaultDialer
	websocket.DefaultDialer = dialerForSession(session)
	return func() {
		if websocket.DefaultDialer != nil {
			websocket.DefaultDialer.NetDialTLSContext = nil
		}
		websocket.DefaultDialer = previous
		if currentSignal.Load() == session {
			currentSignal.Store(nil)
		}
	}
}

func dialerForSession(session *signalSession) *websocket.Dialer {
	d := &websocket.Dialer{HandshakeTimeout: connectTimeout}
	d.NetDialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		return dialStealthSignal(ctx, network, addr, session)
	}
	return d
}

func dialStealthSignal(ctx context.Context, network, addr string, session *signalSession) (net.Conn, error) {
	fp := utlsdial.Resolve(utlsdial.ProfileChrome)
	var browser *stealth.Session
	if session != nil {
		fp = session.fingerprint()
		browser = session.session
	}
	raw, err := utlsdial.DialContextFP(ctx, network, addr, utlsdial.HostFromAddr(addr), utlsdial.WebSocketALPN, fp)
	if err != nil {
		return nil, err
	}
	return stealth.NewBrowserConn(raw, browser), nil
}
