package relay

import (
	"context"
	"crypto/subtle"
	"errors"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	swsengine "github.com/Esteviredzu/shampoore/internal/transport/engine/sws"
)

const (
	DefaultMaxMessageSize = 16 << 20
	defaultPingInterval   = 30 * time.Second
	defaultPongWait       = 45 * time.Second

	tunnelRoomIdleFloor = 90 * time.Second
	defaultWriteTimeout = 10 * time.Second

	streamPath    = "/ws/stream"
	shapePath     = "/ws-shape.json"
	minTickDelay  = 300 * time.Millisecond
	maxTickJitter = 300 * time.Millisecond
	telemetryRead = 16 << 10

	decoyRateWait = 250 * time.Millisecond

	clientQueueCap = 256
)

var clientSendTimeout = 2 * time.Second

type Server struct {
	password       string
	maxMessageSize int64
	pingInterval   time.Duration
	pongWait       time.Duration
	roomUpgrader   websocket.Upgrader
	decoyUpgrader  websocket.Upgrader
	guard          *stealth.ServerGuard

	now       func() time.Time
	tickDelay func() time.Duration
	shape     shapeState

	decoyMu  sync.Mutex
	decoyDir string

	mu    sync.Mutex
	rooms map[string]map[*client]struct{}
}

type clientMessage struct {
	typ  int
	data []byte
}

type client struct {
	conn *websocket.Conn
	send chan clientMessage
	done chan struct{}

	closeOnce sync.Once

	closing chan struct{}

	wg sync.WaitGroup
}

func (c *client) stopWriter() {
	if c == nil || c.closing == nil {
		return
	}
	select {
	case <-c.closing:
	default:
		close(c.closing)
	}
}

func newClient(conn *websocket.Conn) *client {
	return &client{
		conn:    conn,
		closing: make(chan struct{}),
		send:    make(chan clientMessage, clientQueueCap),
		done:    make(chan struct{}),
	}
}

func (c *client) close() {
	c.closeOnce.Do(func() {
		close(c.done)
		if c.conn != nil {
			_ = c.conn.Close()
		}
	})
}

func (c *client) enqueue(msg clientMessage) bool {
	select {
	case <-c.done:
		return false
	default:
	}

	timeout := clientSendTimeout
	if timeout < 0 {
		timeout = 0
	}
	if timeout == 0 {
		select {
		case c.send <- msg:
			return true
		case <-c.done:
			return false
		default:
			return false
		}
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case c.send <- msg:
		return true
	case <-c.done:
		return false
	case <-timer.C:
		return false
	}
}

func New(password string) *Server {
	s := &Server{
		password:       strings.TrimSpace(password),
		maxMessageSize: DefaultMaxMessageSize,
		now:            time.Now,
		rooms:          make(map[string]map[*client]struct{}),
	}
	s.shape.config = swsengine.Default()
	s.shape.source = "embedded " + swsengine.FileName
	s.guard = stealth.NewServerGuard(stealth.ServerGuardConfig{
		HiddenPaths:    []string{shapePath},
		AllowedMethods: []string{http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions},
	})
	base := websocket.Upgrader{
		CheckOrigin:     func(*http.Request) bool { return true },
		ReadBufferSize:  32 << 10,
		WriteBufferSize: 32 << 10,

		EnableCompression: true,
	}
	s.roomUpgrader = base
	s.roomUpgrader.Subprotocols = []string{swsengine.SubprotocolTelemetry}

	s.decoyUpgrader = base
	s.roomUpgrader.Error = s.wsUpgradeError
	s.decoyUpgrader.Error = s.wsUpgradeError
	return s
}

func (s *Server) SetMaxMessageSize(n int64) {
	if n > 0 {
		s.maxMessageSize = n
	}
}

func (s *Server) authorized(r *http.Request, room string) bool {
	if s.password == "" {
		return true
	}
	if swsengine.VerifyAuthToken(room, s.password, swsengine.AuthTokenFromRequest(r), s.now()) {
		return true
	}
	got := r.Header.Get("X-Room-Password")
	if got == "" || len(got) != len(s.password) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(s.password)) == 1
}

func roomFromPath(path string) string {
	const prefix = "/ws/"
	if !strings.HasPrefix(path, prefix) {
		return ""
	}
	room := strings.TrimPrefix(path, prefix)
	if room == "" || strings.Contains(room, "/") {
		return ""
	}
	return room
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case shapePath:

		s.serveDecoy(w, r)
		return
	case streamPath:
		s.serveStream(w, r)
		return
	}
	if room := roomFromPath(r.URL.Path); room != "" {
		s.serveRoom(w, r, room)
		return
	}
	s.serveDecoy(w, r)
}

func (s *Server) serveRoom(w http.ResponseWriter, r *http.Request, room string) {
	if !s.authorized(r, room) {

		s.serveDecoy(w, r)
		return
	}
	conn, err := s.roomUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	s.serveTunnel(room, conn)
}

func (s *Server) serveStream(w http.ResponseWriter, r *http.Request) {
	if !websocket.IsWebSocketUpgrade(r) {
		s.serveDecoy(w, r)
		return
	}

	if room := strings.TrimSpace(r.URL.Query().Get("room")); room != "" {
		if strings.Contains(room, "/") || len(room) > swsengine.MaxRoomLen || !s.authorized(r, room) {
			s.serveDecoy(w, r)
			return
		}
		conn, err := s.roomUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		s.serveTunnel(room, conn)
		return
	}

	s.serveStreamSession(w, r)
}

func (s *Server) wsUpgradeError(w http.ResponseWriter, r *http.Request, status int, err error) {
	s.decoyMu.Lock()
	guard := s.guard
	s.decoyMu.Unlock()
	if guard != nil {
		guard.WSUpgradeError(w, r, status, err)
		return
	}
	http.NotFound(w, r)
}

func (s *Server) serveTunnel(room string, conn *websocket.Conn) {
	conn.SetReadLimit(s.maxMessageSize)
	if s.pingEvery() <= 0 {
		_ = conn.Close()
		return
	}

	wait := s.pongWaitDuration()
	if wait <= 0 {
		wait = defaultPongWait
	}
	_ = conn.SetReadDeadline(time.Now().Add(wait))

	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(wait))
	})

	c := newClient(conn)
	s.add(room, c)
	defer func() {
		s.remove(room, c)
		c.close()
	}()

	go s.writeLoop(c)

	for {
		msgType, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(wait))
		if msgType != websocket.BinaryMessage && msgType != websocket.TextMessage {
			continue
		}
		s.broadcast(room, c, msgType, data)
	}
}

func (s *Server) serveStreamSession(w http.ResponseWriter, r *http.Request) {
	header := http.Header{"Sec-Websocket-Protocol": []string{swsengine.SubprotocolTelemetry}}
	conn, err := s.decoyUpgrader.Upgrade(w, r, header)
	if err != nil {
		return
	}

	helloCh := make(chan swsengine.HelloFrame, 1)
	readerDone := make(chan struct{})
	upgradeToTunnel := make(chan struct{})

	go s.watchFirstFrame(conn, r, helloCh, readerDone, upgradeToTunnel)

	s.serveFeed(conn, r, helloCh, upgradeToTunnel)
}

func (s *Server) watchFirstFrame(conn *websocket.Conn, r *http.Request, helloCh chan<- swsengine.HelloFrame, done chan<- struct{}, upgradeToTunnel chan struct{}) {
	defer close(done)

	limit := int64(swsengine.MaxHelloBytes)
	if shape := s.Shape(); shape.Frame.MaxFrameBytes > 0 {
		limit = int64(shape.Frame.MaxFrameBytes)
	}
	conn.SetReadLimit(limit)

	for first := true; ; first = false {
		msgType, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		if first && msgType == websocket.TextMessage {
			if hello, ok := swsengine.ParseHello(data); ok && s.authorizeHello(r, hello) {
				conn.SetReadLimit(s.maxMessageSize)
				_ = conn.SetReadDeadline(time.Time{})
				select {
				case helloCh <- hello:
				default:
				}
				select {
				case <-upgradeToTunnel:
				case <-time.After(swsengine.HelloReadTimeout):
				}
				return
			}
		}

		if shape := s.Shape(); shape.Frame.MaxMessageBytes > 0 {
			conn.SetReadLimit(int64(shape.Frame.MaxMessageBytes))
		}
	}
}

func (s *Server) authorizeHello(r *http.Request, hello swsengine.HelloFrame) bool {
	if s.password == "" {
		return true
	}
	if swsengine.VerifyAuthToken(hello.Room, s.password, hello.Token, s.now()) {
		return true
	}

	return s.authorized(r, hello.Room)
}

func (s *Server) serveFeed(conn *websocket.Conn, r *http.Request, helloCh <-chan swsengine.HelloFrame, upgraded chan<- struct{}) {
	shape := s.Shape()
	readLimit := int64(shape.Frame.MaxMessageBytes)
	if readLimit <= 0 {
		readLimit = telemetryRead
	}
	conn.SetReadLimit(readLimit)

	c := newClient(conn)
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		s.writeLoop(c)
	}()

	feed := NewFeed(FeedOptions{})
	limiter := decoyLimiter(shape.Rate)
	ctx := r.Context()
	for {
		shape = s.Shape()
		silent := false
		timer := time.NewTimer(s.nextTickDelayFor(silent))
		select {
		case hello := <-helloCh:
			timer.Stop()

			c.stopWriter()
			c.wg.Wait()
			close(upgraded)
			s.serveTunnel(hello.Room, conn)
			return
		case <-ctx.Done():
			timer.Stop()
			c.close()
			c.wg.Wait()
			return
		case <-c.done:
			timer.Stop()
			c.wg.Wait()
			return
		case <-timer.C:
		}

		for _, payload := range feed.Frames(shape) {
			data := payload
			if maxFrame := shape.Frame.MaxFrameBytes; maxFrame > 0 && len(data) > maxFrame {
				data = data[:maxFrame]
			}
			if limiter != nil {
				waitCtx, cancel := context.WithTimeout(ctx, decoyRateWait)
				err := limiter.WaitN(waitCtx, len(data))
				cancel()
				if err != nil {
					if ctx.Err() != nil {
						c.close()
						return
					}
					continue
				}
			}

			if !c.enqueue(clientMessage{typ: websocket.TextMessage, data: data}) {
				return
			}
		}
	}
}

func (s *Server) writeLoop(c *client) {
	for {
		select {
		case <-c.done:
			return
		case <-c.closing:
			return
		case msg := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(defaultWriteTimeout))
			if err := c.conn.WriteMessage(msg.typ, msg.data); err != nil {
				c.close()
				return
			}
		}
	}
}

func (s *Server) add(room string, c *client) {
	s.mu.Lock()
	if s.rooms[room] == nil {
		s.rooms[room] = make(map[*client]struct{})
	}
	s.rooms[room][c] = struct{}{}
	s.mu.Unlock()
}

func (s *Server) remove(room string, c *client) {
	s.mu.Lock()
	if conns := s.rooms[room]; conns != nil {
		delete(conns, c)
		if len(conns) == 0 {
			delete(s.rooms, room)
		}
	}
	s.mu.Unlock()
}

func (s *Server) broadcast(room string, from *client, msgType int, data []byte) {
	s.mu.Lock()
	targets := make([]*client, 0, len(s.rooms[room]))
	for c := range s.rooms[room] {
		if c != from {
			targets = append(targets, c)
		}
	}
	s.mu.Unlock()

	msg := clientMessage{typ: msgType, data: data}
	for _, c := range targets {

		if !c.enqueue(msg) {
			c.close()
		}
	}
}

func (s *Server) RoomSize(room string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.rooms[room])
}

func (s *Server) CloseAll() {
	s.mu.Lock()
	var all []*client
	for _, conns := range s.rooms {
		for c := range conns {
			all = append(all, c)
		}
	}
	s.rooms = make(map[string]map[*client]struct{})
	s.mu.Unlock()
	for _, c := range all {
		c.close()
	}
}

func (s *Server) Run(ctx context.Context, addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: s, ReadHeaderTimeout: 10 * time.Second}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		s.CloseAll()
		_ = srv.Shutdown(shutdownCtx)
		return nil
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func (s *Server) RoomNames() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.rooms))
	for room := range s.rooms {
		out = append(out, room)
	}
	sort.Strings(out)
	return out
}
