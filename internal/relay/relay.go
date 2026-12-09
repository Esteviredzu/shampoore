package relay

import (
	"context"
	"crypto/subtle"
	"errors"
	"math/rand/v2"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/wsshape"
)

const (
	DefaultMaxMessageSize = 16 << 20
	defaultPingInterval   = 30 * time.Second
	defaultPongWait       = 45 * time.Second
	defaultWriteTimeout   = 10 * time.Second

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

	feed      *Feed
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
}

func newClient(conn *websocket.Conn) *client {
	return &client{
		conn: conn,
		send: make(chan clientMessage, clientQueueCap),
		done: make(chan struct{}),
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
		feed:           NewFeed(FeedOptions{}),
		now:            time.Now,
		rooms:          make(map[string]map[*client]struct{}),
	}
	s.shape.config = wsshape.Default()
	s.shape.source = "embedded " + wsshape.FileName
	s.guard = stealth.NewServerGuard(stealth.ServerGuardConfig{
		AllowedMethods: []string{http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions},
	})
	base := websocket.Upgrader{
		CheckOrigin:     func(*http.Request) bool { return true },
		ReadBufferSize:  32 << 10,
		WriteBufferSize: 32 << 10,
	}
	s.roomUpgrader = base
	s.roomUpgrader.Subprotocols = []string{SubprotocolTelemetry}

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
	if VerifyAuthToken(room, s.password, authTokenFromRequest(r), s.now()) {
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
		s.serveShape(w, r)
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
	room := strings.TrimSpace(r.URL.Query().Get("room"))
	if room != "" {
		if strings.Contains(room, "/") || !s.authorized(r, room) {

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

	s.serveTelemetry(w, r)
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

	stopPing := make(chan struct{})
	defer close(stopPing)
	go s.pingLoop(c, stopPing)

	for {
		msgType, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		if msgType != websocket.BinaryMessage && msgType != websocket.TextMessage {
			continue
		}
		s.broadcast(room, c, msgType, data)
	}
}

func (s *Server) serveTelemetry(w http.ResponseWriter, r *http.Request) {
	header := http.Header{"Sec-Websocket-Protocol": []string{SubprotocolTelemetry}}
	conn, err := s.decoyUpgrader.Upgrade(w, r, header)
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()

	shape := s.Shape()
	readLimit := int64(shape.Frame.MaxMessageBytes)
	if readLimit <= 0 {
		readLimit = telemetryRead
	}
	conn.SetReadLimit(readLimit)
	c := newClient(conn)
	go s.writeLoop(c)
	defer func() { c.close() }()

	closed := make(chan struct{})
	var lastUplink atomic.Int64
	lastUplink.Store(time.Now().UnixNano())
	go func() {
		defer close(closed)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
			lastUplink.Store(time.Now().UnixNano())
		}
	}()

	stopPing := make(chan struct{})
	defer close(stopPing)
	go s.pingLoop(c, stopPing)

	limiter := decoyLimiter(shape.Rate)
	ctx := r.Context()
	for {
		shape = s.Shape()
		silent := false
		if idle := durationMs(shape.Decoy.IdleIntervalMs); idle > 0 {
			silent = time.Since(time.Unix(0, lastUplink.Load())) >= idle
		}
		timer := time.NewTimer(s.nextTickDelayFor(silent))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-closed:
			timer.Stop()
			return
		case <-timer.C:
		}

		for _, payload := range s.feed.Frames(shape) {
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
						return
					}
					continue
				}
			}
			if !c.enqueue(clientMessage{typ: websocket.BinaryMessage, data: data}) {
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
		case msg := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(defaultWriteTimeout))
			if err := c.conn.WriteMessage(msg.typ, msg.data); err != nil {
				c.close()
				return
			}
		}
	}
}

func (s *Server) pingLoop(c *client, stop <-chan struct{}) {
	interval := s.pingEvery()
	timer := time.NewTimer(jitterPing(interval))
	defer timer.Stop()
	for {
		select {
		case <-stop:
			return
		case <-c.done:
			return
		case <-timer.C:
			if !c.enqueue(clientMessage{typ: websocket.PingMessage}) {
				c.close()
				return
			}
			timer.Reset(jitterPing(interval))
		}
	}
}

func jitterPing(interval time.Duration) time.Duration {
	if interval <= 0 {
		interval = defaultPingInterval
	}
	return interval + time.Duration(rand.Int64N(int64(interval/5)+1))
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
