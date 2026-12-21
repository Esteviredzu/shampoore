package livekit

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
	"golang.org/x/net/proxy"

	"github.com/Esteviredzu/shampoore/internal/core/channel/vp8"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/names"
	"github.com/Esteviredzu/shampoore/internal/netdial"
	"github.com/Esteviredzu/shampoore/internal/retry"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

const (
	connectTimeout = 30 * time.Second

	joinTimeout = connectTimeout + 10*time.Second

	reconnectBaseDelay = 500 * time.Millisecond

	reconnectMaxDelay = 15 * time.Second

	resolveAllTimeout = 5 * time.Second
)

var iceTransportPolicy = webrtc.ICETransportPolicyRelay

var iceTransportPolicyServer = webrtc.ICETransportPolicyRelay

var iceProxyDialer = func() proxy.Dialer { return netdial.NewProtectedDialer() }

func SetICEDialerFactory(fn func() proxy.Dialer) {
	if fn == nil {
		iceProxyDialer = func() proxy.Dialer { return netdial.NewProtectedDialer() }
		return
	}
	iceProxyDialer = fn
}

func ICEDialerFactory() func() proxy.Dialer {
	return iceProxyDialer
}

type roomConnectOptions struct {
	Timeout            time.Duration
	ICETransportPolicy webrtc.ICETransportPolicy
	ProxyDialer        proxy.Dialer
}

func defaultRoomConnectOptions() roomConnectOptions {
	return chooseRoomConnectOptions(connectTimeout)
}

func serverRoomConnectOptions() roomConnectOptions {
	return roomConnectOptions{
		Timeout:            connectTimeout,
		ICETransportPolicy: iceTransportPolicyServer,
		ProxyDialer:        iceProxyDialer(),
	}
}

func chooseRoomConnectOptions(timeout time.Duration) roomConnectOptions {
	if timeout <= 0 {
		timeout = connectTimeout
	}
	return roomConnectOptions{
		Timeout:            timeout,
		ICETransportPolicy: iceTransportPolicy,
		ProxyDialer:        iceProxyDialer(),
	}
}

func (o roomConnectOptions) options() []lksdk.ConnectOption {
	opts := []lksdk.ConnectOption{
		lksdk.WithConnectTimeout(o.Timeout),
		lksdk.WithICETransportPolicy(o.ICETransportPolicy),
	}
	if o.ProxyDialer != nil {
		opts = append(opts, lksdk.WithICEProxyDialer(o.ProxyDialer))
	}
	return opts
}

type Provider struct {
	cfg    Config
	logger logging.ContextLogger
	ctx    context.Context
	cancel context.CancelFunc

	pipeMu sync.Mutex
	pipe   *Pipe

	signal *signalSession

	restoreSignal func()

	roomMu   sync.Mutex
	room     *lksdk.Room
	closing  bool
	identity string

	disconnected chan struct{}

	publishMu      sync.Mutex
	publishTracker publishFailureTracker

	iceHosts atomic.Pointer[[]string]

	started  atomic.Bool
	stopped  atomic.Bool
	stopOnce sync.Once
	wg       sync.WaitGroup

	connectedOnce atomic.Bool

	audio *audioTrack

	startAttempt atomic.Int32
	joinMu       sync.Mutex
	joinCancel   context.CancelFunc

	retryGate *retry.Gate
	retryKey  string
}

func NewProvider(
	ctx context.Context,
	cfg Config,
	logger logging.ContextLogger,
) (*Provider, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	identity := cfg.Identity
	if identity == "" {
		identity = strings.TrimSpace(cfg.UserID)
	}
	if identity == "" {
		identity = names.Random()
	}

	p := &Provider{
		cfg:          cfg,
		logger:       logger,
		identity:     identity,
		disconnected: make(chan struct{}, 1),
		pipe:         newPipe(nil, cfg.DataTopic, ""),
		audio:        newAudioTrack(logger),
		signal:       newSignalSession(cfg.UTLSProfile, cfg.SignalURL),
	}
	p.restoreSignal = installSignalDialer(p.signal)

	p.retryGate = retry.FromContext(ctx)
	p.retryKey = "livekit/" + sanitizeRoomKey(cfg.Room)
	p.ctx, p.cancel = context.WithCancel(ctx)

	if err := p.start(ctx); err != nil {
		return nil, err
	}

	return p, nil
}

func (p *Provider) start(ctx context.Context) error {
	if p.stopped.Load() {
		return errors.New("livekit: provider is stopped")
	}
	if !p.started.CompareAndSwap(false, true) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		p.started.Store(false)
		return err
	}

	go p.connectLoop()
	return nil
}

func (p *Provider) connectLoop() {
	delay := reconnectBaseDelay
	for {
		if p.stopped.Load() || p.ctx.Err() != nil {
			return
		}
		attempt := int(p.startAttempt.Load())
		release, waited, waitErr := p.retryGate.Acquire(p.ctx, p.retryKey)
		if waitErr != nil {
			return
		}
		if p.logger != nil && waited > time.Second {
			p.logger.Debug("livekit: join waited ", waited, " in the retry queue")
		}
		err := p.connect()
		release(err)
		if err != nil {
			if p.logger != nil {
				p.logger.Warn("livekit: connect: ", err)
			}
			if pipe := p.Pipe(); pipe != nil {
				pipe.SetLastError(err)
			}
			p.startAttempt.Store(int32(attempt + 1))

			wait := delay
			if fast, ok := transport.FastRetry(attempt); ok && !p.connectedOnce.Load() {
				wait = fast
			}
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
			case <-p.disconnected:

				timer.Stop()
			case <-p.ctx.Done():
				timer.Stop()
				return
			}
			if wait == delay {
				if delay *= 2; delay > reconnectMaxDelay {
					delay = reconnectMaxDelay
				}
			}
			continue
		}
		p.startAttempt.Store(0)
		p.connectedOnce.Store(true)

		p.retryGate.Engage()
		p.retryGate.Stable(p.retryKey)
		p.wg.Add(1)
		go p.supervise()
		return
	}
}

func sanitizeRoomKey(room string) string {
	part := sanitizeRoomPart(room)
	if part == "" {
		return "default"
	}
	return part
}

func (p *Provider) Ready() <-chan struct{} {
	p.pipeMu.Lock()
	pipe := p.pipe
	p.pipeMu.Unlock()
	if pipe == nil {
		return nil
	}
	return pipe.Ready()
}

func (p *Provider) connectOptions() roomConnectOptions {
	opts := chooseRoomConnectOptions(transport.AttemptTimeout(int(p.startAttempt.Load()), connectTimeout))
	opts.ICETransportPolicy = webrtc.ICETransportPolicyRelay
	return opts
}

func (p *Provider) connect() error {
	token, signalURL, roomName, err := p.connectionToken()
	if err != nil {
		return err
	}

	opts := p.connectOptions()

	cb := &lksdk.RoomCallback{
		ParticipantCallback: lksdk.ParticipantCallback{
			OnDataPacket: func(data lksdk.DataPacket, params lksdk.DataReceiveParams) {
				p.pipeMu.Lock()
				pipe := p.pipe
				p.pipeMu.Unlock()
				if pipe == nil {
					return
				}
				switch pkt := data.(type) {
				case *lksdk.UserDataPacket:
					if pkt.Topic == p.cfg.DataTopic {
						pipe.PushIncoming(pkt.Payload, params.SenderIdentity)
					}
				}
			},
		},
		OnParticipantConnected: func(rp *lksdk.RemoteParticipant) {
			if rp == nil {
				return
			}
			identity := rp.Identity()
			if p.logger != nil {
				p.logger.Info("livekit: remote participant joined: ", identity)
			}
			p.pipeMu.Lock()
			pipe := p.pipe
			p.pipeMu.Unlock()
			if pipe == nil {
				return
			}
			if !pipe.PeerJoined(identity) {

				return
			}

			pipe.DrainOutbound()
			pipe.firePeerReset()
			pipe.SignalReset(fmt.Errorf("%w: livekit: peer joined", transport.ErrTransportReset))
		},
		OnParticipantDisconnected: func(rp *lksdk.RemoteParticipant) {
			identity := ""
			if rp != nil {
				identity = rp.Identity()
			}
			if p.logger != nil {
				if identity != "" {
					p.logger.Warn("livekit: remote participant left: ", identity)
				} else {
					p.logger.Warn("livekit: remote participant left")
				}
			}
			p.pipeMu.Lock()
			pipe := p.pipe
			p.pipeMu.Unlock()
			if pipe == nil {
				return
			}

			rid := pipe.GetRemoteID()
			if rid != "" && identity != "" && rid != identity {
				return
			}
			pipe.PeerLeft()
			pipe.firePeerReset()
			pipe.SignalReset(fmt.Errorf("%w: livekit: peer left", transport.ErrTransportReset))
		},
		OnDisconnected: func() {
			p.roomMu.Lock()
			closing := p.closing
			p.roomMu.Unlock()
			if closing {
				return
			}
			if p.logger != nil {
				p.logger.Warn("livekit: room disconnected unexpectedly")
			}
			p.signalDisconnected()
		},
	}

	room := lksdk.NewRoom(cb)

	joinBudget := joinTimeout
	if opts.Timeout+10*time.Second < joinBudget {
		joinBudget = opts.Timeout + 10*time.Second
	}
	ctx, cancel := context.WithTimeout(p.ctx, joinBudget)
	p.joinMu.Lock()
	p.joinCancel = cancel
	p.joinMu.Unlock()
	err = room.JoinWithContextAndToken(ctx, signalURL, token, opts.options()...)
	cancel()
	p.joinMu.Lock()
	p.joinCancel = nil
	p.joinMu.Unlock()
	if err != nil {
		return fmt.Errorf("livekit: connect: %w", err)
	}

	if p.stopped.Load() {
		room.Disconnect()
		return errors.New("livekit: provider stopped during connect")
	}

	if opts.ICETransportPolicy == webrtc.ICETransportPolicyRelay && !roomAdvertisesTURN(room) {
		if p.logger != nil {
			p.logger.Warn("livekit: the SFU advertises no TURN server; refusing to fall back to host candidates. " +
				"Enable turn.enabled on the relay or point the route at an SFU with TURN")
		}
		room.Disconnect()
		return errors.New("livekit: relay-only media requires a TURN server")
	}
	p.rememberICEServers(room)

	p.roomMu.Lock()
	p.room = room

	p.roomMu.Unlock()

	p.pipeMu.Lock()
	reused := p.connectedOnce.Load()
	if p.pipe == nil {
		p.pipe = newPipe(nil, p.cfg.DataTopic, "")
	}
	pipe := p.pipe
	p.pipeMu.Unlock()

	pipe.SetDeadHandler(func() {
		p.requestReconnect("peer heartbeat lost")
	})
	pipe.SetPublishErrorHandler(p.notePublishError)
	pipe.SetRoomConnectedFunc(p.isRoomConnected)
	pipe.SetWarmHandler(p.logWarmResult)

	prevRemote := pipe.GetRemoteID()
	pipe.PeerLeft()
	pipe.SetAdoptFirstPacket(true)
	if rps := room.GetRemoteParticipants(); len(rps) > 0 {
		pipe.SetRemoteID(rps[0].Identity())
	}
	nextRemote := ""
	if rps := room.GetRemoteParticipants(); len(rps) > 0 {
		nextRemote = rps[0].Identity()
	}
	p.rememberICEServers(room)
	p.afterReconnect(pipe, reused, prevRemote, nextRemote)

	pipe.AttachLocal(room.LocalParticipant)
	p.attachAudio(ctx, room)

	p.roomMu.Lock()
	p.closing = false
	p.roomMu.Unlock()

	if p.logger != nil {
		p.logger.Info("livekit: room=", roomName,
			" identity=", p.identity,
			" remote=", pipe.GetRemoteID(),
			" topic=", p.cfg.DataTopic)
	}

	return nil
}

func (p *Provider) afterReconnect(pipe *Pipe, reused bool, prevRemote, nextRemote string) {
	if pipe == nil || !reused {
		return
	}
	if prevRemote != "" && nextRemote != "" && prevRemote != nextRemote {
		pipe.DrainOutbound()
		pipe.firePeerReset()
		if p.logger != nil {
			p.logger.Info("livekit: peer changed from ", prevRemote, " to ", nextRemote,
				"; restarting the secure handshake")
		}
		return
	}
	pipe.ResetLiveness()
	if p.logger != nil {
		p.logger.Info("livekit: room reconnected; keeping the secure session")
	}
}

func (p *Provider) attachAudio(ctx context.Context, room *lksdk.Room) {
	if p == nil || room == nil || !p.cfg.audioTrackEnabled() {
		return
	}
	p.audio.detach()
	p.audio.attach(ctx, room.LocalParticipant)
}

const publishReconnectGrace = 3 * time.Second

type publishFailureTracker struct {
	grace time.Duration
	first time.Time
}

func (t *publishFailureTracker) observeFailure(now, lastOK time.Time) bool {
	grace := t.grace
	if grace <= 0 {
		grace = publishReconnectGrace
	}
	if !lastOK.IsZero() && now.Sub(lastOK) < grace {
		t.first = time.Time{}
		return false
	}
	if t.first.IsZero() {
		t.first = now
		return false
	}
	if now.Sub(t.first) < grace {
		return false
	}
	t.first = time.Time{}
	return true
}

func (p *Provider) logWarmResult(err error) {
	if p.logger == nil {
		return
	}
	if err != nil {
		p.logger.Warn("livekit: publisher warm-up failed; the first frame will retry: ", err)
		return
	}
	p.logger.Info("livekit: publisher datachannel warmed up")
}

func (p *Provider) notePublishError(err error) {
	if p.stopped.Load() {
		return
	}
	var lastOK time.Time
	if pipe := p.Pipe(); pipe != nil {
		lastOK = pipe.LastPublishOK()
	}
	p.publishMu.Lock()
	reconnect := p.publishTracker.observeFailure(time.Now(), lastOK)
	p.publishMu.Unlock()
	if !reconnect {
		if p.logger != nil {
			p.logger.Warn("livekit: datachannel publish failed (keeping the room): ", err)
		}
		return
	}
	p.requestReconnect("datachannel publish failed")
}

func (p *Provider) signalDisconnected() {
	select {
	case p.disconnected <- struct{}{}:
	default:
	}
}

func (p *Provider) requestReconnect(reason string) {
	if p.stopped.Load() {
		return
	}
	p.roomMu.Lock()
	busy := p.closing || p.room == nil
	p.roomMu.Unlock()
	if busy {
		return
	}
	if p.logger != nil && reason != "" {
		p.logger.Warn("livekit: ", reason, "; reconnecting")
	}
	p.signalDisconnected()
}

func (p *Provider) supervise() {
	defer p.wg.Done()
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-p.disconnected:
		}

		if p.ctx.Err() != nil {
			return
		}

		p.logger.Info("livekit: reconnecting...")

		p.roomMu.Lock()
		p.closing = true
		oldRoom := p.room
		p.room = nil
		p.roomMu.Unlock()
		if oldRoom != nil {
			oldRoom.Disconnect()
		}

		delay := reconnectBaseDelay
		for {
			select {
			case <-p.ctx.Done():
				return
			case <-time.After(delay):
			}

			if p.ctx.Err() != nil {
				return
			}

			release, waited, waitErr := p.retryGate.Acquire(p.ctx, p.retryKey)
			if waitErr != nil {
				return
			}
			if p.logger != nil && waited > time.Second {
				p.logger.Debug("livekit: reconnect waited ", waited, " in the retry queue")
			}
			connectErr := p.connect()
			release(connectErr)
			if connectErr != nil {
				p.logger.Warn("livekit: reconnect failed: ", connectErr)
				if pipe := p.Pipe(); pipe != nil {
					pipe.SetLastError(connectErr)
				}
				delay *= 2
				if delay > reconnectMaxDelay {
					delay = reconnectMaxDelay
				}
				continue
			}
			p.retryGate.Stable(p.retryKey)
			p.logger.Info("livekit: reconnected")
			break
		}
	}
}

func (p *Provider) connectionToken() (token, signalURL, room string, err error) {
	signalURL = p.cfg.SignalURL
	room = p.cfg.Room

	if strings.TrimSpace(p.cfg.Token) != "" {
		return p.cfg.Token, signalURL, room, nil
	}

	token, err = makeTokenFor(p.cfg.APIKey, p.cfg.APISecret, room, p.identity, p.cfg.clientTokenTTL())
	if err != nil {
		return "", "", "", fmt.Errorf("livekit: make token: %w", err)
	}
	return token, signalURL, room, nil
}

func (p *Provider) Pipe() *Pipe {
	p.pipeMu.Lock()
	defer p.pipeMu.Unlock()
	return p.pipe
}

func (p *Provider) NotifyNetworkChanged() {
	if p.stopped.Load() {
		return
	}

	p.startAttempt.Store(0)

	p.retryGate.Poke()
	p.joinMu.Lock()
	cancel := p.joinCancel
	p.joinMu.Unlock()
	if cancel != nil {
		cancel()
	}
	p.roomMu.Lock()
	busy := p.closing || p.room == nil
	p.roomMu.Unlock()
	if busy {

		select {
		case p.disconnected <- struct{}{}:
		default:
		}
		return
	}
	p.signalDisconnected()
}

func (p *Provider) ResetPools() {}

func (p *Provider) Start(ctx context.Context) error { return p.start(ctx) }

func (p *Provider) Stop(ctx context.Context) error {
	p.stopOnce.Do(func() {
		p.stopped.Store(true)
		if p.cancel != nil {
			p.cancel()
		}

		p.audio.detach()
		if p.restoreSignal != nil {
			p.restoreSignal()
			p.restoreSignal = nil
		}

		p.pipeMu.Lock()
		pipe := p.pipe
		p.pipeMu.Unlock()

		if pipe != nil {
			pipe.DetachLocal()
		}

		p.roomMu.Lock()
		p.closing = true
		room := p.room
		p.room = nil
		p.roomMu.Unlock()
		if room != nil {
			room.Disconnect()
		}

		if pipe != nil {
			if err := pipe.Stop(ctx); err != nil && p.logger != nil {
				p.logger.Warn("livekit: stop pipe: ", err)
			}
		}

		p.wg.Wait()
	})
	return nil
}

func (p *Provider) Tunnel() *vp8.Tunnel { return nil }

func (p *Provider) BypassHosts() []string {
	hosts := signalBypassHosts(p.cfg.SignalURL)
	if extra := p.iceHosts.Load(); extra != nil {
		hosts = appendUnique(hosts, *extra...)
	}
	return hosts
}

func roomAdvertisesTURN(room *lksdk.Room) bool {
	if room == nil || room.LocalParticipant == nil {
		return false
	}
	for _, pc := range []*webrtc.PeerConnection{
		room.LocalParticipant.GetPublisherPeerConnection(),
		room.LocalParticipant.GetSubscriberPeerConnection(),
	} {
		if pc == nil {
			continue
		}
		for _, server := range pc.GetConfiguration().ICEServers {
			for _, raw := range server.URLs {
				lower := strings.ToLower(strings.TrimSpace(raw))
				if strings.HasPrefix(lower, "turn:") || strings.HasPrefix(lower, "turns:") {
					return true
				}
			}
		}
	}
	return false
}

func (p *Provider) rememberICEServers(room *lksdk.Room) {
	if room == nil || room.LocalParticipant == nil {
		return
	}
	var hosts []string
	for _, pc := range []*webrtc.PeerConnection{
		room.LocalParticipant.GetPublisherPeerConnection(),
		room.LocalParticipant.GetSubscriberPeerConnection(),
	} {
		if pc == nil {
			continue
		}
		cfg := pc.GetConfiguration()
		for _, server := range cfg.ICEServers {
			for _, raw := range server.URLs {
				host := iceServerHost(raw)
				if host == "" {
					continue
				}
				hosts = appendUnique(hosts, host)
				hosts = appendUnique(hosts, resolveAllIPs(context.Background(), host)...)
			}
		}
	}
	if len(hosts) == 0 {
		return
	}
	p.iceHosts.Store(&hosts)
}

func iceServerHost(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	switch strings.ToLower(u.Scheme) {
	case "stun", "stuns", "turn", "turns":
	default:
		return ""
	}
	rest := u.Opaque
	if rest == "" {
		rest = u.Host
	}
	if rest == "" {
		return ""
	}
	if i := strings.IndexAny(rest, "?#"); i >= 0 {
		rest = rest[:i]
	}
	if host, _, splitErr := net.SplitHostPort(rest); splitErr == nil {
		return strings.Trim(host, "[]")
	}

	return strings.Trim(rest, "[]")
}

func appendUnique(dst []string, items ...string) []string {
	seen := make(map[string]struct{}, len(dst)+len(items))
	for _, item := range dst {
		seen[item] = struct{}{}
	}
	for _, item := range items {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if _, ok := seen[item]; ok {
			continue
		}
		seen[item] = struct{}{}
		dst = append(dst, item)
	}
	return dst
}

func signalBypassHosts(signalURL string) []string {
	seen := make(map[string]struct{})
	var bypass []string
	add := func(raw string) {
		u, err := url.Parse(strings.TrimSpace(raw))
		if err != nil || u.Hostname() == "" {
			return
		}
		host := u.Hostname()
		candidates := append([]string{host}, resolveAllIPs(context.Background(), host)...)
		for _, item := range candidates {
			if item == "" {
				continue
			}
			if _, ok := seen[item]; ok {
				continue
			}
			seen[item] = struct{}{}
			bypass = append(bypass, item)
		}
	}
	add(signalURL)
	return bypass
}

func resolveAllIPs(ctx context.Context, host string) []string {
	if ip := net.ParseIP(strings.Trim(host, "[]")); ip != nil {
		return []string{ip.String()}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	rctx, cancel := context.WithTimeout(ctx, resolveAllTimeout)
	defer cancel()
	addrs, err := net.DefaultResolver.LookupIPAddr(rctx, host)
	if err != nil {
		return netdial.ResolveIPv4(ctx, host)
	}
	out := make([]string, 0, len(addrs))
	seen := make(map[string]struct{}, len(addrs))
	for _, addr := range addrs {
		if addr.IP == nil {
			continue
		}
		s := addr.IP.String()
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

func iceBypassAddrs(pcs []*webrtc.PeerConnection) []string {
	seen := make(map[string]struct{})
	var out []string
	add := func(addr string) {
		addr = strings.Trim(strings.TrimSpace(addr), "[]")
		if addr == "" || net.ParseIP(addr) == nil {
			return
		}
		if _, ok := seen[addr]; ok {
			return
		}
		seen[addr] = struct{}{}
		out = append(out, addr)
	}

	for _, pc := range pcs {
		if pc == nil {
			continue
		}

		if pair, err := selectedICEPair(pc); err == nil && pair != nil {
			if pair.Remote != nil {
				add(pair.Remote.Address)
			}
			if pair.Local != nil {
				add(pair.Local.Address)
			}
		}
		for _, cand := range candidateStatsAddrs(pc) {
			add(cand)
		}
	}
	return out
}

func candidateStatsAddrs(pc *webrtc.PeerConnection) []string {
	if pc == nil {
		return nil
	}
	report := pc.GetStats()
	var out []string
	for _, stat := range report {
		cand, ok := stat.(webrtc.ICECandidateStats)
		if !ok {
			continue
		}
		if cand.IP != "" {
			out = append(out, cand.IP)
		}
	}
	return out
}

func selectedICEPair(pc *webrtc.PeerConnection) (*webrtc.ICECandidatePair, error) {
	if pc == nil {
		return nil, errors.New("livekit: nil peer connection")
	}
	if sctp := pc.SCTP(); sctp != nil {
		if tr := sctp.Transport(); tr != nil {
			if ice := tr.ICETransport(); ice != nil {
				return ice.GetSelectedCandidatePair()
			}
		}
	}
	for _, sender := range pc.GetSenders() {
		if tr := sender.Transport(); tr != nil {
			if ice := tr.ICETransport(); ice != nil {
				return ice.GetSelectedCandidatePair()
			}
		}
	}
	for _, receiver := range pc.GetReceivers() {
		if tr := receiver.Transport(); tr != nil {
			if ice := tr.ICETransport(); ice != nil {
				return ice.GetSelectedCandidatePair()
			}
		}
	}
	return nil, errors.New("livekit: no ICE transport")
}

func (p *Provider) ConnectedIPs() []string {
	p.roomMu.Lock()
	room := p.room
	p.roomMu.Unlock()
	if room == nil {
		return nil
	}
	lp := room.LocalParticipant
	if lp == nil {
		return nil
	}
	var pcs []*webrtc.PeerConnection
	if pc := lp.GetPublisherPeerConnection(); pc != nil {
		pcs = append(pcs, pc)
	}
	if pc := lp.GetSubscriberPeerConnection(); pc != nil {
		pcs = append(pcs, pc)
	}
	return iceBypassAddrs(pcs)
}

func (p *Provider) isRoomConnected() bool {
	p.roomMu.Lock()
	room := p.room
	closing := p.closing
	p.roomMu.Unlock()
	if room == nil || closing {
		return false
	}
	return room.ConnectionState() == lksdk.ConnectionStateConnected
}

func (p *Provider) ConnectedIPsFunc() func() []string { return p.ConnectedIPs }
