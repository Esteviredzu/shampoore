package yandex

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
)

var (
	boardsWSPath = "wss://socket92.boards.yandex.ru/socket.io/?EIO=4&transport=websocket"
	boardsOrigin = "https://boards.yandex.ru"
)

const (
	reconnectInitialDelay = 1 * time.Second
	reconnectMaxDelay     = 30 * time.Second

	maxBoardFrameBytes = 32 << 20
)

type BoardConfig struct {
	QueueSize         int
	HeartbeatDisabled bool
	UTLSProfile       string
	Session           *stealth.Session
}

func DefaultBoardConfig() BoardConfig {
	return BoardConfig{QueueSize: 65536}
}

type BoardConnectionRestored struct {
	Generation int
}

type BoardClient struct {
	logger logging.ContextLogger
	creds  *Credentials
	cfg    BoardConfig

	mu         sync.Mutex
	ws         *websocket.Conn
	writeMu    sync.Mutex
	connected  bool
	closing    bool
	generation int

	eventQueue chan any

	ackMu           sync.Mutex
	ackWaiters      map[int]chan any
	packetIDCounter int

	initialObjects []map[string]any

	readerDone       chan struct{}
	supervisorCancel context.CancelFunc
	cancel           context.CancelFunc
	ctx              context.Context
	wg               sync.WaitGroup
}

func NewBoardClient(logger logging.ContextLogger, creds *Credentials, cfg BoardConfig) *BoardClient {
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 65536
	}
	return &BoardClient{
		logger:          logger,
		creds:           creds,
		cfg:             cfg,
		eventQueue:      make(chan any, cfg.QueueSize),
		ackWaiters:      make(map[int]chan any),
		packetIDCounter: 8,
		readerDone:      make(chan struct{}, 1),
	}
}

func (c *BoardClient) EventQueue() <-chan any { return c.eventQueue }

func (c *BoardClient) InitialObjects() []map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]map[string]any, len(c.initialObjects))
	copy(out, c.initialObjects)
	return out
}

func (c *BoardClient) Connect(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	if c.connected {
		c.mu.Unlock()
		return nil
	}
	c.closing = false
	runCtx, cancel := context.WithCancel(ctx)
	c.cancel = cancel
	c.ctx = runCtx
	c.wg.Add(1)
	c.mu.Unlock()
	defer c.wg.Done()
	if err := stealth.SleepCtx(runCtx, stealth.Jitter(stealth.JitterSpec{Base: 375 * time.Millisecond, Spread: 0.6, Min: 150 * time.Millisecond, Max: 600 * time.Millisecond})); err != nil {
		cancel()
		return err
	}

	if err := c.establishConnection(runCtx); err != nil {
		cancel()
		return err
	}

	c.mu.Lock()
	c.generation++
	c.connected = true
	c.mu.Unlock()

	c.wg.Add(1)
	go func() { defer c.wg.Done(); c.readerLoop(runCtx) }()

	c.wg.Add(1)
	go func() { defer c.wg.Done(); c.supervisor(runCtx) }()

	return nil
}

func (c *BoardClient) Close() error {
	c.mu.Lock()
	c.closing = true
	c.connected = false
	if c.cancel != nil {
		c.cancel()
		c.cancel = nil
	}
	ws := c.ws
	c.ws = nil
	c.mu.Unlock()

	c.ackMu.Lock()
	for _, ch := range c.ackWaiters {
		close(ch)
	}
	c.ackWaiters = make(map[int]chan any)
	c.ackMu.Unlock()

	if ws != nil {
		_ = ws.Close(websocket.StatusNormalClosure, "closing")
	}
	c.wg.Wait()
	return nil
}

func (c *BoardClient) NotifyNetworkChanged() {
	c.mu.Lock()
	ws := c.ws
	closing := c.closing
	c.mu.Unlock()
	if ws == nil || closing {
		return
	}
	if c.logger != nil {
		c.logger.Info("yandex-board: network changed, reconnecting")
	}
	if err := ws.Close(websocket.StatusGoingAway, "network changed"); err != nil && c.logger != nil {
		c.logger.Debug("yandex-board: close for reconnect: ", err)
	}
}

func (c *BoardClient) establishConnection(ctx context.Context) error {
	if c.logger != nil {
		c.logger.Debug("connecting to Yandex Boards...")
	}

	sess := c.cfg.Session
	if sess == nil {
		sess = stealth.NewSession(stealth.SessionConfig{Profile: utlsdial.Profile(c.cfg.UTLSProfile), AcceptLanguage: yandexAcceptLanguage})
	}
	opts := &websocket.DialOptions{
		HTTPClient: sess.HTTPClient(stealth.HTTPClientOptions{HTTP1Only: true}),
		HTTPHeader: func() http.Header {
			h := sess.WSHeaders(boardsWSPath, nil)
			h.Set("Cookie", c.creds.Cookie)
			h.Set("Origin", boardsOrigin)
			h.Set("X-Auth-Proxy", "true")
			return h
		}(),
	}

	ws, resp, err := websocket.Dial(ctx, boardsWSPath, opts)
	if err != nil {
		if resp != nil {
			if resp.Body != nil {
				_ = resp.Body.Close()
			}
			return errors.New("websocket dial: status " +
				strconv.Itoa(resp.StatusCode) + ": " + err.Error())
		}
		return err
	}
	ws.SetReadLimit(maxBoardFrameBytes)

	c.mu.Lock()
	c.ws = ws
	c.mu.Unlock()

	if c.logger != nil {
		c.logger.Debug("WebSocket connection established")
	}

	if err := c.engineHandshake(ctx); err != nil {
		_ = ws.Close(websocket.StatusInternalError, "engine.io failed")
		return err
	}
	if err := c.socketIOConnect(ctx); err != nil {
		_ = ws.Close(websocket.StatusInternalError, "socket.io failed")
		return err
	}
	if err := c.subscribeIM(ctx); err != nil {
		_ = ws.Close(websocket.StatusInternalError, "im failed")
		return err
	}
	if err := c.subscribeDashboard(ctx); err != nil {
		_ = ws.Close(websocket.StatusInternalError, "dashboard failed")
		return err
	}
	if err := c.getParticipantNumbers(ctx); err != nil {
		_ = ws.Close(websocket.StatusInternalError, "participants failed")
		return err
	}
	if err := c.dashboardIn(ctx); err != nil {
		return err
	}
	if err := c.dashboardIn(ctx); err != nil {
		return err
	}
	if err := c.dashboardHeartbeat(ctx, 3); err != nil {
		return err
	}

	c.logger.Debug("Board connection established")
	return nil
}

func (c *BoardClient) sendRaw(ctx context.Context, data string) error {
	c.mu.Lock()
	ws := c.ws
	c.mu.Unlock()
	if ws == nil {
		return errors.New("websocket not connected")
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.logger.Trace(">>> RAW: ", data)
	return ws.Write(ctx, websocket.MessageText, []byte(data))
}

func (c *BoardClient) recvRaw(ctx context.Context) (string, error) {
	c.mu.Lock()
	ws := c.ws
	c.mu.Unlock()
	if ws == nil {
		return "", errors.New("websocket not connected")
	}
	readCtx := ctx
	var cancel context.CancelFunc
	if timeout := boardReadTimeout(); timeout > 0 {
		readCtx, cancel = context.WithTimeout(ctx, timeout)
	}
	_, data, err := ws.Read(readCtx)
	if cancel != nil {
		cancel()
	}
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func boardReadTimeout() time.Duration {
	if idle.CurrentState() == idle.DeepIdle {
		return 0
	}
	return 3 * boardHeartbeatDelay()
}

func (c *BoardClient) readerLoop(ctx context.Context) {
	defer func() {
		select {
		case c.readerDone <- struct{}{}:
		default:
		}
	}()

	for {
		c.mu.Lock()
		if c.closing {
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()

		raw, err := c.recvRaw(ctx)
		if err != nil {
			c.mu.Lock()
			closing := c.closing
			c.mu.Unlock()
			if !closing {
				c.logger.Warn("reader loop error: ", err)
			}
			return
		}

		if raw == EnginePing {
			if err := c.sendRaw(ctx, Pong()); err != nil {
				return
			}
			continue
		}

		pkt, err := Parse(raw)
		if err != nil {
			continue
		}

		switch pkt.SocketType {
		case SocketACK:
			if pkt.HasID {
				c.ackMu.Lock()
				ch, ok := c.ackWaiters[pkt.PacketID]
				c.ackMu.Unlock()
				if ok {
					select {
					case ch <- pkt.Payload:
					default:
					}
				}
			}
		case SocketEvent:
			select {
			case c.eventQueue <- pkt.Payload:
			case <-ctx.Done():
				return
			}
		}
	}
}

func (c *BoardClient) supervisor(ctx context.Context) {
	delay := reconnectInitialDelay

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.readerDone:
		}

		c.mu.Lock()
		if c.closing {
			c.mu.Unlock()
			return
		}
		c.connected = false
		if c.ws != nil {
			_ = c.ws.Close(websocket.StatusAbnormalClosure, "reconnecting")
			c.ws = nil
		}
		c.mu.Unlock()

		c.ackMu.Lock()
		for _, ch := range c.ackWaiters {
			close(ch)
		}
		c.ackWaiters = make(map[int]chan any)
		c.ackMu.Unlock()

		c.logger.Warn("connection lost; reconnecting...")

		delay = reconnectInitialDelay
		for {
			c.logger.Info("reconnecting in ", delay)

			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return
			}

			if err := c.establishConnection(ctx); err != nil {
				c.logger.Warn("reconnect failed: ", err)
				delay *= 2
				if delay > reconnectMaxDelay {
					delay = reconnectMaxDelay
				}
				continue
			}

			c.mu.Lock()
			c.generation++
			c.connected = true
			gen := c.generation
			c.mu.Unlock()

			select {
			case c.eventQueue <- &BoardConnectionRestored{Generation: gen}:
			default:
			}

			c.logger.Info("connection restored (generation ", gen, ")")

			c.wg.Add(1)
			go func() { defer c.wg.Done(); c.readerLoop(ctx) }()
			break
		}
	}
}

func (c *BoardClient) nextPacketID() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	id := c.packetIDCounter
	c.packetIDCounter++
	return id
}

func (c *BoardClient) SendDashboardEvent(ctx context.Context, payload map[string]any, waitAck bool) (any, error) {
	packetID := c.nextPacketID()

	pkt, err := Event("dashboard", payload, packetID)
	if err != nil {
		return nil, err
	}

	var ackCh chan any
	if waitAck {
		ackCh = make(chan any, 1)
		c.ackMu.Lock()
		c.ackWaiters[packetID] = ackCh
		c.ackMu.Unlock()
		defer func() {
			c.ackMu.Lock()
			delete(c.ackWaiters, packetID)
			c.ackMu.Unlock()
		}()
	}

	if err := c.sendRaw(ctx, pkt); err != nil {
		return nil, err
	}

	if !waitAck {
		return nil, nil
	}

	select {
	case ack, ok := <-ackCh:
		if !ok {
			return nil, errors.New("connection closed while waiting for ACK")
		}
		return ack, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *BoardClient) SendObjects(ctx context.Context, objects []map[string]any, valueChanges map[string]bool, waitAck bool) (any, error) {
	payload := map[string]any{
		"action": "modify-objects",
		"data": map[string]any{
			"objects":      objects,
			"valueChanges": valueChanges,
		},
		"participant": c.creds.Participant,
	}

	result, err := c.SendDashboardEvent(ctx, payload, waitAck)
	if err != nil {
		return nil, err
	}

	if waitAck {
		if arr, ok := result.([]any); ok && len(arr) > 0 {
			if first, ok := arr[0].(map[string]any); ok {
				if r, ok := first["result"].(bool); ok && r {
					return result, nil
				}
			}
		}
		return nil, errors.New("modify-objects failed")
	}

	return nil, nil
}

func (c *BoardClient) DropObjects(ctx context.Context, objects []map[string]any) error {
	if len(objects) == 0 {
		return nil
	}

	payload := map[string]any{
		"action":      "drop-objects",
		"data":        map[string]any{"objects": objects},
		"participant": c.creds.Participant,
	}

	_, err := c.SendDashboardEvent(ctx, payload, false)
	return err
}

func (c *BoardClient) SendHeartbeat(ctx context.Context, packetID int) error {
	payload := map[string]any{
		"action":      "heartbeat",
		"data":        map[string]any{},
		"participant": c.creds.Participant,
	}

	pkt, err := Event("dashboard", payload, packetID)
	if err != nil {
		return err
	}
	return c.sendRaw(ctx, pkt)
}

func (c *BoardClient) StartPeriodicHeartbeat(ctx context.Context) {
	if c.cfg.HeartbeatDisabled {
		c.logger.Info("yandex-board: periodic heartbeat disabled")
		return
	}
	c.mu.Lock()
	if c.closing || !c.connected {
		c.mu.Unlock()
		return
	}
	if c.ctx != nil {
		ctx = c.ctx
	}
	c.wg.Add(1)
	c.mu.Unlock()
	go func() {
		defer c.wg.Done()
		timer := time.NewTimer(boardHeartbeatDelay())
		defer timer.Stop()
		changes := idle.Current().Changes()
		for {
			select {
			case <-ctx.Done():
				return
			case <-changes:

				changes = idle.Current().Changes()
				if idle.CurrentState() == idle.DeepIdle {

					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					continue
				}
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(boardHeartbeatDelay())
			case <-timer.C:
				if idle.CurrentState() == idle.DeepIdle {
					continue
				}
				packetID := c.nextPacketID()
				if err := c.SendHeartbeat(ctx, packetID); err != nil {
					if c.logger != nil {
						c.logger.Warn("heartbeat failed: ", err)
					}
				}
				timer.Reset(boardHeartbeatDelay())
			}
		}
	}()
}

func boardHeartbeatDelay() time.Duration {
	base := 20 * time.Second
	if idle.CurrentState() == idle.Idle {
		base = 60 * time.Second
	}
	delta := int64(base / 5)
	offset := rand.Int64N(2*delta+1) - delta
	return base + time.Duration(offset)
}
