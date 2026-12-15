package bond

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/multipipe/stagger"
	"github.com/Esteviredzu/shampoore/internal/multipipe/status"
	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/multiplexing/tunnel"
	"github.com/Esteviredzu/shampoore/internal/retry"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

var payloadBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 65536)
		return &b
	},
}

func getPayloadBuf(minSize int) *[]byte {
	bp := payloadBufPool.Get().(*[]byte)
	if cap(*bp) < minSize {
		*bp = make([]byte, minSize)
	}
	*bp = (*bp)[:minSize]
	return bp
}

func putPayloadBuf(bp *[]byte) {
	if bp != nil && cap(*bp) <= 128*1024 {
		payloadBufPool.Put(bp)
	}
}

type transportTube struct {
	t transport.Transport
}

func (tt *transportTube) Send(ctx context.Context, data []byte) error {
	return tt.t.Send(ctx, data)
}
func (tt *transportTube) Receive(ctx context.Context) ([]byte, error) {
	return tt.t.Receive(ctx)
}
func (tt *transportTube) MaxMessageSize() int { return tt.t.MaxMessageSize() }

func (tt *transportTube) Degraded() bool {
	if d, ok := tt.t.(interface{ Degraded() bool }); ok {
		return d.Degraded()
	}
	return false
}

func (tt *transportTube) LastError() string {
	if tt == nil || tt.t == nil {
		return ""
	}
	if e, ok := tt.t.(interface{ LastError() string }); ok {
		return e.LastError()
	}
	if e, ok := tt.t.(interface{ LastError() error }); ok {
		if err := e.LastError(); err != nil {
			return err.Error()
		}
	}
	return ""
}

func (tt *transportTube) SelfHealing() bool {
	if tt == nil || tt.t == nil {
		return false
	}
	if s, ok := tt.t.(interface{ SelfHealing() bool }); ok {
		return s.SelfHealing()
	}
	return false
}

func (tt *transportTube) RestartTransport(ctx context.Context) error {
	if tt == nil || tt.t == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if r, ok := tt.t.(interface {
		RestartTransport(context.Context) error
	}); ok {
		return r.RestartTransport(ctx)
	}
	stopCtx, cancel := context.WithTimeout(ctx, tubeRestartStopTimeout)
	stopErr := tt.t.Stop(stopCtx)
	cancel()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if startErr := tt.t.Start(ctx); startErr != nil {
		if stopErr != nil {
			return fmt.Errorf("%w (stop: %v)", startErr, stopErr)
		}
		return startErr
	}
	return nil
}

func (tt *transportTube) TransportGeneration() uint32 {
	if tt == nil || tt.t == nil {
		return 0
	}
	if gen, ok := tt.t.(interface{ TransportGeneration() uint32 }); ok {
		return gen.TransportGeneration()
	}
	return 0
}

const recreateDelay = 200 * time.Millisecond

const tubeRestartStopTimeout = 5 * time.Second

const readyCollectWindow = 800 * time.Millisecond

var startReadyBudget = 4 * time.Second

type startResult struct {
	idx     int
	err     error
	ready   bool
	lastErr string
}

func tubeLastError(tr any) string {
	if tr == nil {
		return ""
	}
	if e, ok := tr.(interface{ LastError() error }); ok {
		if err := e.LastError(); err != nil {
			return err.Error()
		}
	}
	if e, ok := tr.(interface{ LastError() string }); ok {
		if msg := strings.TrimSpace(e.LastError()); msg != "" {
			return msg
		}
	}
	if e, ok := tr.(interface{ ReadyError() error }); ok {
		if err := e.ReadyError(); err != nil {
			return err.Error()
		}
	}
	return ""
}

type tubeStartState struct {
	mu    sync.Mutex
	state []string
	errs  []string
}

func newTubeStartState(n int) *tubeStartState {
	st := &tubeStartState{state: make([]string, n), errs: make([]string, n)}
	for i := range st.state {
		st.state[i] = status.StatePending
	}
	return st
}

func (s *tubeStartState) set(idx int, state string) {
	if s == nil || idx < 0 || idx >= len(s.state) {
		return
	}
	s.mu.Lock()
	s.state[idx] = state
	s.mu.Unlock()
}

func (s *tubeStartState) setError(idx int, err error) {
	if s == nil || err == nil || idx < 0 || idx >= len(s.errs) {
		return
	}
	s.mu.Lock()
	s.errs[idx] = err.Error()
	s.mu.Unlock()
}

func (s *tubeStartState) snapshot() ([]string, []string) {
	if s == nil {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	states := append([]string(nil), s.state...)
	errs := append([]string(nil), s.errs...)
	return states, errs
}

type connManager struct {
	mu      sync.Mutex
	ctx     context.Context
	names   []string
	tubes   []tubeLike
	logger  logging.ContextLogger
	conn    *BondConn
	created time.Time
	closed  bool
	payload int

	retired []uint32

	resetPending bool

	provenReady map[string]bool

	networkGraceUntil atomic.Int64

	retryGate *retry.Gate
}

func newConnManager(
	ctx context.Context,
	names []string,
	tubes []tubeLike,
	logger logging.ContextLogger,
) *connManager {
	return &connManager{
		ctx:     ctx,
		names:   names,
		tubes:   tubes,
		logger:  logger,
		payload: aggregateMaxPayload(tubes),
	}
}

func (cm *connManager) MaxPayload() int {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	return cm.payload
}

func (cm *connManager) tubeCount() int {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	return len(cm.names)
}

func (cm *connManager) addTube(name string, tube tubeLike, ready bool) {
	if tube == nil {
		return
	}
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.closed {
		return
	}
	found := false
	for i, n := range cm.names {
		if n == name {
			cm.tubes[i] = tube
			found = true
			break
		}
	}
	if !found {
		cm.names = append(cm.names, name)
		cm.tubes = append(cm.tubes, tube)
	}
	cm.payload = aggregateMaxPayload(cm.tubes)
	if ready {
		if cm.provenReady == nil {
			cm.provenReady = make(map[string]bool, len(cm.names))
		}
		cm.provenReady[name] = true
	}
	if cm.conn != nil {
		cm.conn.addSubflow(name, tube, ready)
	}
	if cm.logger != nil && found {

		cm.logger.Debug("bond: tube ", name, " replaced; awaiting the fresh peer session")
	}
}

func (cm *connManager) markConfirmed(names []string) {
	if len(names) == 0 {
		return
	}
	cm.mu.Lock()
	if cm.provenReady == nil {
		cm.provenReady = make(map[string]bool, len(names))
	}
	for _, name := range names {
		cm.provenReady[name] = true
	}
	conn := cm.conn
	cm.mu.Unlock()
	if conn != nil {
		for _, name := range names {
			conn.noteReadySubflow(name)
		}
	}
}

func (cm *connManager) dropTube(name string) {
	cm.mu.Lock()
	conn := cm.conn
	closed := cm.closed
	cm.mu.Unlock()
	if closed || conn == nil {
		return
	}
	conn.dropSubflow(name)
}

func (cm *connManager) noteNetworkChange() {
	until := time.Now().Add(networkChangeSendBudget).UnixNano()
	cm.networkGraceUntil.Store(until)
	cm.mu.Lock()
	conn := cm.conn
	cm.mu.Unlock()
	if conn != nil {
		conn.networkGraceUntil.Store(until)
	}
}

func (cm *connManager) acquire() *BondConn {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if cm.closed || cm.ctx.Err() != nil {
		return nil
	}
	if cm.conn != nil && cm.conn.terminalErr() == nil && !cm.conn.isClosed() {
		return cm.conn
	}
	if cm.conn != nil {
		_ = cm.conn.Close()
		cm.retireSessionLocked(cm.conn.session)
		cm.conn = nil
	}

	replacing := !cm.created.IsZero()
	if replacing {
		if wait := recreateDelay - time.Since(cm.created); wait > 0 {
			select {
			case <-cm.ctx.Done():
				return nil
			case <-time.After(wait):
			}
			if cm.ctx.Err() != nil {
				return nil
			}
		}
	}
	if len(cm.tubes) > 0 {
		cm.payload = aggregateMaxPayload(cm.tubes)
	}
	cm.conn = newBondConnWithRetired(cm.ctx, cm.names, cm.tubes, cm.logger, cm.retired, cm.retryGate)
	if until := cm.networkGraceUntil.Load(); until > 0 {
		cm.conn.networkGraceUntil.Store(until)
	}
	if cm.payload > 0 {

		if cur := cm.conn.MaxPayload(); cur <= 0 || cm.payload < cur {
			cm.conn.maxPayload.Store(int64(cm.payload))
		}
	}
	if len(cm.provenReady) > 0 {
		for _, name := range cm.names {
			if cm.provenReady[name] {
				cm.conn.noteReadySubflow(name)
			}
		}
	}
	cm.created = time.Now()
	if replacing {

		cm.resetPending = true
	}
	if cm.logger != nil {
		if replacing {
			cm.logger.Warn("bond: connection recreated over live subflows (session=", cm.conn.session, ")")
		} else {
			cm.logger.Debug("bond: connection started (session=", cm.conn.session, ")")
		}
	}
	return cm.conn
}

func (cm *connManager) retireSessionLocked(session uint32) {
	if session == 0 {
		return
	}
	for _, id := range cm.retired {
		if id == session {
			return
		}
	}
	cm.retired = append(cm.retired, session)
	if len(cm.retired) > maxRetiredSessions {
		cm.retired = cm.retired[len(cm.retired)-maxRetiredSessions:]
	}
}

func (cm *connManager) takeReset() bool {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	pending := cm.resetPending
	cm.resetPending = false
	return pending
}

func (cm *connManager) Close() error {
	cm.mu.Lock()
	cm.closed = true
	conn := cm.conn
	cm.mu.Unlock()
	if conn != nil {
		return conn.Close()
	}
	return nil
}

type connTransport struct {
	c          *BondConn
	session    *connManager
	maxPayload int
	numTubes   int
}

func (ct *connTransport) Start(context.Context) error { return nil }
func (ct *connTransport) Stop(context.Context) error  { return nil }

func (ct *connTransport) current() *BondConn {
	if ct.session != nil {
		return ct.session.acquire()
	}
	return ct.c
}

func (ct *connTransport) Send(ctx context.Context, data []byte) error {
	conn := ct.current()
	if conn == nil {
		return fmt.Errorf("%w: bond: no connection", transport.ErrTransportReset)
	}
	_, err := conn.WriteContext(ctx, data)
	return err
}

func (ct *connTransport) Receive(ctx context.Context) ([]byte, error) {
	conn := ct.current()
	if conn == nil {
		return nil, fmt.Errorf("%w: bond: no connection", transport.ErrTransportReset)
	}
	if ct.session != nil && ct.session.takeReset() {
		return nil, fmt.Errorf("%w: bond: connection recreated", transport.ErrTransportReset)
	}
	buf := getPayloadBuf(ct.maxPayload)
	defer putPayloadBuf(buf)
	n, err := conn.ReadContext(ctx, *buf)
	if err != nil {
		if ctx.Err() != nil {
			return nil, err
		}
		if ct.session != nil {
			_ = ct.session.acquire()
			ct.session.takeReset()
		}
		if !errors.Is(err, transport.ErrTransportReset) {
			err = fmt.Errorf("%w: %v", transport.ErrTransportReset, err)
		}
		return nil, err
	}
	out := make([]byte, n)
	copy(out, (*buf)[:n])
	return out, nil
}

func (ct *connTransport) MaxMessageSize() int {
	if ct.session != nil {
		return ct.session.MaxPayload()
	}
	return ct.maxPayload
}

func (ct *connTransport) BytesDelivered() int64 { return 0 }
func (ct *connTransport) BytesAcked() int64     { return 0 }

type Mux struct {
	transports []transport.Transport
	names      []string
	logger     logging.ContextLogger

	session *connManager
	inner   multiplexing.StreamMultiplexer

	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex

	doneMu     sync.Mutex
	done       chan struct{}
	doneClosed bool

	runID     uint64
	started   bool
	starting  bool
	startDone chan struct{}

	startStates *tubeStartState

	bg sync.WaitGroup

	userID      string
	exitNodeID  string
	active      []transport.Transport
	activeNames []string

	statusMu sync.Mutex
	statusAt time.Time
	statusTx map[string]int64
	statusRx map[string]int64

	everReadyNames map[string]bool

	retryGate *retry.Gate
}

func (m *Mux) SetRetryGate(gate *retry.Gate) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.retryGate = gate
	m.mu.Unlock()
}

func (m *Mux) SetIdentity(userID, exitNodeID string) {
	m.mu.Lock()
	m.userID = userID
	m.exitNodeID = exitNodeID
	m.mu.Unlock()
}

func NewMux(
	transports []transport.Transport,
	names []string,
	logger logging.ContextLogger,
) (*Mux, error) {
	if len(transports) == 0 {
		return nil, fmt.Errorf("bond: no transports")
	}
	if len(names) != len(transports) {
		return nil, fmt.Errorf("bond: names/transports length mismatch")
	}
	return &Mux{
		transports: transports,
		names:      names,
		logger:     logger,
		done:       make(chan struct{}),
	}, nil
}

func (m *Mux) NotifyNetworkChanged() {
	m.mu.Lock()
	session := m.session
	m.mu.Unlock()
	if session != nil {
		session.noteNetworkChange()
	}
	for _, t := range m.transports {
		if n, ok := t.(interface{ NotifyNetworkChanged() }); ok {
			n.NotifyNetworkChanged()
		}
	}
}

func (m *Mux) ResetPools() {
	if m == nil {
		return
	}
	for _, t := range m.transports {
		transport.ResetPools(t)
	}
}

func (m *Mux) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	m.mu.Lock()
	if m.started || m.starting {
		m.mu.Unlock()
		return nil
	}
	m.starting = true
	m.runID++
	runID := m.runID
	done := make(chan struct{})
	m.startDone = done
	m.ctx, m.cancel = context.WithCancel(ctx)
	runCtx := m.ctx
	runCancel := m.cancel
	m.doneMu.Lock()
	if m.done == nil || m.doneClosed {
		m.done = make(chan struct{})
		m.doneClosed = false
	}
	m.doneMu.Unlock()
	logger := m.logger
	userID := m.userID
	exitNodeID := m.exitNodeID
	gate := m.retryGate
	transports := append([]transport.Transport(nil), m.transports...)
	names := append([]string(nil), m.names...)
	m.mu.Unlock()

	finish := func(err error) error {
		m.mu.Lock()
		if m.runID == runID {
			m.starting = false
			if m.startDone == done {
				m.startDone = nil
			}
			if err != nil {
				m.started = false
			}
		}
		m.mu.Unlock()
		close(done)
		return err
	}

	stopEvery := func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, t := range transports {
			if t != nil {
				_ = t.Stop(stopCtx)
			}
		}
	}

	secured := transports

	order, delays := stagger.Schedule(len(secured))
	startStates := newTubeStartState(len(secured))
	m.mu.Lock()
	m.startStates = startStates
	m.mu.Unlock()

	results := make(chan startResult, len(secured))
	for slot, idx := range order {
		idx, slot := idx, slot
		go func() {
			if delay := delays[slot]; delay > 0 {
				startStates.set(idx, status.StatePending)
				select {
				case <-runCtx.Done():
					results <- startResult{idx: idx, err: runCtx.Err()}
					return
				case <-time.After(delay):
				}
			}
			startStates.set(idx, status.StateConnecting)
			begin := time.Now()
			err := secured[idx].Start(runCtx)
			if err == nil && logger != nil {
				logger.Debug("bond: subflow ", names[idx], " started in ", time.Since(begin))
			}
			ready := false
			var notReadyErr error
			if err == nil {
				readyCtx, cancelReady := context.WithTimeout(runCtx, startReadyBudget)
				if waitErr := transport.WaitReady(readyCtx, secured[idx]); waitErr == nil {
					ready = true
				} else {
					notReadyErr = waitErr
					if logger != nil {
						logger.Debug("bond: subflow ", names[idx], " not ready yet: ", waitErr)
					}
				}
				cancelReady()
			}
			lastErr := tubeLastError(secured[idx])
			switch {
			case err != nil:
				startStates.setError(idx, err)
				startStates.set(idx, status.StateDead)
			case !ready:

				msg := lastErr
				if msg == "" {
					msg = fmt.Sprintf("bond: subflow %s is not ready yet: %v", names[idx], notReadyErr)
				}
				startStates.setError(idx, errors.New(msg))
				startStates.set(idx, status.StateConnecting)
			default:
				startStates.set(idx, status.StateReady)
			}
			results <- startResult{idx: idx, err: err, ready: ready, lastErr: lastErr}
		}()
	}

	readyNames := make([]string, 0, len(secured))
	readyTubes := make([]tubeLike, 0, len(secured))
	readyTransports := make([]transport.Transport, 0, len(secured))

	confirmedNames := make([]string, 0, len(secured))
	started := make([]int, 0, len(secured))
	received := 0
	remaining := len(secured)
	var firstErr error

	budget := time.NewTimer(startReadyBudget)
	defer budget.Stop()

	var collectTimer, graceTimer *time.Timer
	var collectC, graceC <-chan time.Time

	defer func() {
		if collectTimer != nil {
			collectTimer.Stop()
		}
		if graceTimer != nil {
			graceTimer.Stop()
		}
	}()
	armCollect := func() {
		if collectTimer != nil {
			return
		}
		collectTimer = time.NewTimer(readyCollectWindow)
		collectC = collectTimer.C
	}
	armGrace := func() {
		if graceTimer != nil {
			return
		}
		graceTimer = time.NewTimer(readyCollectWindow)
		graceC = graceTimer.C
	}

	collected := func() bool {
		return len(readyNames) > 0 && len(readyNames) >= len(secured)
	}

wait:
	for received < len(secured) {
		if collected() {
			break
		}
		select {
		case <-runCtx.Done():
			break wait
		case <-budget.C:
			if len(readyNames) > 0 {
				break wait
			}
			if logger != nil {
				logger.Debug("bond: no subflow became ready within ", startReadyBudget,
					"; giving the starting set ", readyCollectWindow, " more")
			}
			armGrace()
		case <-graceC:
			graceC = nil

			gate.Engage()
			break wait
		case <-collectC:
			collectC = nil
			break wait
		case res := <-results:
			received++
			remaining = len(secured) - received
			if res.err != nil {
				if firstErr == nil {
					firstErr = fmt.Errorf("bond: start transport %s: %w", names[res.idx], res.err)
				}
				if logger != nil {
					logger.Warn("bond: subflow ", names[res.idx], " failed to start: ", res.err)
				}
				stopTransport(secured[res.idx])
				continue
			}
			if !res.ready {

				started = append(started, res.idx)
				continue
			}
			readyNames = append(readyNames, names[res.idx])
			readyTubes = append(readyTubes, &transportTube{t: secured[res.idx]})
			readyTransports = append(readyTransports, secured[res.idx])
			confirmedNames = append(confirmedNames, names[res.idx])

			gate.Engage()
			armCollect()
		}
	}

	if len(readyNames) == 0 {

		for _, idx := range started {
			readyNames = append(readyNames, names[idx])
			readyTubes = append(readyTubes, &transportTube{t: secured[idx]})
			readyTransports = append(readyTransports, secured[idx])
		}
	}
	pending := remaining

	if len(readyNames) == 0 {
		runCancel()
		stopEvery()
		if firstErr == nil {
			if err := runCtx.Err(); err != nil {
				firstErr = fmt.Errorf("%w: bond: start cancelled", err)
			} else {
				firstErr = fmt.Errorf("bond: no subflow could be started")
			}
		}
		return finish(firstErr)
	}

	session := newConnManager(runCtx, readyNames, readyTubes, logger)
	session.retryGate = gate
	session.markConfirmed(confirmedNames)
	ct := &connTransport{
		session:    session,
		maxPayload: session.MaxPayload(),
		numTubes:   len(secured),
	}
	aggregate := ct.MaxMessageSize()

	cfg := tunnel.Config{
		FlushThreshold: aggregate,
		FlushInterval:  20 * time.Millisecond,
		FlushJitter:    10 * time.Millisecond,
		UserID:         userID,
		ExitNodeID:     exitNodeID,
		Idle:           idle.Current(),
	}
	inner := tunnel.New(ct, logger, cfg)
	if err := inner.Start(runCtx); err != nil {
		_ = session.Close()
		runCancel()
		stopEvery()
		return finish(fmt.Errorf("bond: tunnel start: %w", err))
	}

	m.mu.Lock()

	if m.runID != runID || m.ctx == nil || m.ctx.Err() != nil {
		m.mu.Unlock()
		stopCtx, cancelStop := context.WithTimeout(context.Background(), 5*time.Second)
		_ = inner.Stop(stopCtx)
		cancelStop()
		_ = session.Close()
		stopEvery()
		return finish(fmt.Errorf("%w: bond: mux stopped during start", context.Canceled))
	}
	m.session = session
	m.inner = inner
	m.active = append(m.active, readyTransports...)
	m.activeNames = append(m.activeNames, readyNames...)
	m.started = true
	m.mu.Unlock()

	if logger != nil {
		logger.Info("bond: started with ", len(readyNames), "/", len(names), " subflows",
			" per_tube_payload=", ct.maxPayload,
			" aggregate_payload=", aggregate,
			" flush_threshold=", aggregate)
	}

	go m.watchInner(runID, runCtx, inner)

	if pending > 0 {
		m.bg.Add(1)
		go func() {
			defer m.bg.Done()
			m.adoptLateStarts(runID, runCtx, results, pending, secured, names)
		}()
	}
	return finish(nil)
}

func (m *Mux) adoptLateStarts(runID uint64, runCtx context.Context, results <-chan startResult, pending int, secured []transport.Transport, names []string) {
	for i := 0; i < pending; i++ {
		var res startResult
		select {
		case res = <-results:
		case <-runCtx.Done():
			return
		}
		if res.err != nil {
			if m.logger != nil {
				m.logger.Warn("bond: subflow ", names[res.idx], " failed to start: ", res.err)
			}
			stopTransport(secured[res.idx])
			continue
		}
		m.mu.Lock()
		started := m.started && m.runID == runID
		session := m.session
		if started {
			m.active = append(m.active, secured[res.idx])
			m.activeNames = append(m.activeNames, names[res.idx])
		}
		states := m.startStates
		m.mu.Unlock()
		if states != nil {
			if res.ready {
				states.set(res.idx, status.StateReady)
				if g := m.gate(); g != nil {
					g.Engage()
				}
			} else {
				if res.lastErr != "" {
					states.setError(res.idx, errors.New(res.lastErr))
				}
				states.set(res.idx, status.StateConnecting)
			}
		}
		if !started || session == nil {
			stopTransport(secured[res.idx])
			continue
		}
		session.addTube(names[res.idx], &transportTube{t: secured[res.idx]}, res.ready)
		if m.logger != nil {
			m.logger.Info("bond: late subflow ", names[res.idx], " joined the active pool")
		}
	}
}

func (m *Mux) gate() *retry.Gate {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.retryGate
}

func (m *Mux) watchInner(runID uint64, runCtx context.Context, inner *tunnel.TunnelMultiplexer) {
	if inner == nil {
		return
	}
	done := inner.Done()
	if done == nil {
		return
	}
	select {
	case <-done:
		m.mu.Lock()
		current := m.started && m.runID == runID && m.inner == inner
		m.mu.Unlock()
		if !current {
			return
		}
		if m.logger != nil {
			m.logger.Warn("bond: inner tunnel session ended; failing the bond multiplexer")
		}
		m.closeDone()
	case <-runCtx.Done():
	}
}

func (m *Mux) Done() <-chan struct{} {
	m.doneMu.Lock()
	defer m.doneMu.Unlock()
	return m.done
}

func (m *Mux) closeDone() {
	m.doneMu.Lock()
	if !m.doneClosed && m.done != nil {
		m.doneClosed = true
		close(m.done)
	}
	m.doneMu.Unlock()
}

func (m *Mux) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	m.mu.Lock()
	if !m.started && !m.starting {
		m.mu.Unlock()
		return nil
	}
	starting := m.starting
	startDone := m.startDone
	cancel := m.cancel
	runID := m.runID
	inner := m.inner
	session := m.session
	active := append([]transport.Transport(nil), m.active...)
	activeNames := append([]string(nil), m.activeNames...)
	m.inner = nil
	m.session = nil
	m.active = nil
	m.activeNames = nil
	m.started = false
	m.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if starting && startDone != nil {
		select {
		case <-startDone:
		case <-ctx.Done():
			return ctx.Err()
		}

		m.mu.Lock()
		if inner == nil {
			inner = m.inner
		}
		if session == nil {
			session = m.session
		}
		if len(active) == 0 && len(m.active) > 0 {
			active = append(active, m.active...)
			activeNames = append(activeNames, m.activeNames...)
		}
		m.inner = nil
		m.session = nil
		m.active = nil
		m.activeNames = nil
		m.started = false
		m.mu.Unlock()
	}
	m.bg.Wait()

	if inner != nil {
		_ = inner.Stop(ctx)
	}
	if session != nil {
		_ = session.Close()
	}

	seen := make(map[string]struct{}, len(active)+len(m.transports))
	stopOne := func(name string, t transport.Transport) {
		if t == nil {
			return
		}
		if _, ok := seen[name]; ok {
			return
		}
		seen[name] = struct{}{}
		_ = t.Stop(ctx)
	}
	for i := len(active) - 1; i >= 0; i-- {
		name := ""
		if i < len(activeNames) {
			name = activeNames[i]
		}
		stopOne(name, active[i])
	}
	for i := len(m.transports) - 1; i >= 0; i-- {
		name := ""
		if i < len(m.names) {
			name = m.names[i]
		}
		stopOne(name, m.transports[i])
	}

	m.mu.Lock()
	if m.runID == runID && !m.starting {
		m.ctx = nil
		m.cancel = nil
	}
	m.mu.Unlock()
	m.closeDone()
	return nil
}

func (m *Mux) OpenStream(ctx context.Context, metadata map[string]any) (multiplexing.Stream, error) {
	m.mu.Lock()
	inner := m.inner
	m.mu.Unlock()
	if inner == nil {
		return nil, fmt.Errorf("bond: mux not started")
	}
	return inner.OpenStream(ctx, metadata)
}

func (m *Mux) AcceptStream(ctx context.Context) (multiplexing.Stream, error) {
	m.mu.Lock()
	inner := m.inner
	m.mu.Unlock()
	if inner == nil {
		return nil, fmt.Errorf("bond: mux not started")
	}
	return inner.AcceptStream(ctx)
}

func (m *Mux) Metrics() Metrics {
	m.mu.Lock()
	session := m.session
	m.mu.Unlock()
	if session == nil {
		return Metrics{}
	}
	conn := session.acquire()
	if conn == nil {
		return Metrics{}
	}
	return conn.Metrics()
}

func (m *Mux) acquireConn() *BondConn {
	m.mu.Lock()
	session := m.session
	m.mu.Unlock()
	if session == nil {
		return nil
	}
	return session.acquire()
}

func (m *Mux) MultipipeStatus() status.Snapshot {
	m.mu.Lock()
	session := m.session
	started := m.started
	starting := m.starting
	startStates := m.startStates
	names := append([]string(nil), m.names...)
	active := append([]string(nil), m.activeNames...)
	m.mu.Unlock()

	if !started && !starting {
		return status.New(status.ModeBond)
	}

	var snaps []SubflowSnapshot
	if session != nil {
		if conn := session.acquire(); conn != nil {
			snaps = conn.Metrics().Tubes
		}
	}

	byName := make(map[string]SubflowSnapshot, len(snaps))
	for _, snap := range snaps {
		byName[snap.Name] = snap
	}
	startStatesSnapshot, startErrs := startStates.snapshot()
	nameIdx := make(map[string]int, len(names))
	for i, name := range names {
		nameIdx[name] = i
	}

	now := time.Now()

	m.statusMu.Lock()
	defer m.statusMu.Unlock()

	elapsed := now.Sub(m.statusAt)
	if m.statusAt.IsZero() || elapsed <= 0 || elapsed > 5*time.Second {
		elapsed = 0
	}
	if m.statusTx == nil {
		m.statusTx = make(map[string]int64, len(names))
		m.statusRx = make(map[string]int64, len(names))
	}
	if m.everReadyNames == nil {
		m.everReadyNames = make(map[string]bool, len(names))
	}
	for name, snap := range byName {
		if snap.EverReady {
			m.everReadyNames[name] = true
		}
	}

	out := status.New(status.ModeBond)
	ordered := unionNames(names, active)
	display := status.DisplayNames(ordered)
	for i, name := range ordered {
		idx, ok := nameIdx[name]
		snap, have := byName[name]

		entry := status.Subflow{Name: display[i]}

		startState := ""
		if ok && startStatesSnapshot != nil && idx < len(startStatesSnapshot) {

			startState = startStatesSnapshot[idx]
		}
		switch {
		case !started && !starting:
			startState = status.StatePending
		case starting && startState == "":
			startState = status.StateConnecting
		case startState == "":
			startState = status.StateConnecting
		}
		entry.State = stateFor(snap, have, startState, have && snap.EverReady || m.everReadyNames[name])

		if have {
			entry.RTTMs = snap.SRTT.Milliseconds()
			entry.TxBytes = snap.SentBytes
			entry.RxBytes = snap.RecvBytes
			entry.LastError = snap.LastError
			if entry.LastError == "" && ok && startErrs != nil && idx < len(startErrs) {
				entry.LastError = startErrs[idx]
			}
			entry.IdleMs = status.IdleMsSince(snap.LastRecv, now)
			if elapsed > 0 {
				if d := snap.SentBytes - m.statusTx[name]; d > 0 {
					entry.TxBps = int64(float64(d) / elapsed.Seconds())
				}
				if d := snap.RecvBytes - m.statusRx[name]; d > 0 {
					entry.RxBps = int64(float64(d) / elapsed.Seconds())
				}
			}
			m.statusTx[name] = snap.SentBytes
			m.statusRx[name] = snap.RecvBytes
		} else if ok && startErrs != nil && idx < len(startErrs) {
			entry.LastError = startErrs[idx]
		}
		out.Subflows = append(out.Subflows, entry)
	}

	m.statusAt = now
	return out
}

func stateFor(snap SubflowSnapshot, hasSnap bool, startState string, everReady bool) string {
	if !hasSnap {

		if startState == status.StatePending && !everReady {
			return status.StatePending
		}
		return status.StateConnecting
	}
	if !everReady {

		if startState == status.StatePending {
			return status.StatePending
		}
		return status.StateConnecting
	}
	if snap.Dead {
		if snap.Restarting {

			return status.StateConnecting
		}
		if snap.Parked {

			return status.StateReady
		}
		return status.StateDead
	}

	return status.StateReady
}

func unionNames(a, b []string) []string {
	if len(b) == 0 {
		return a
	}
	out := append([]string(nil), a...)
	seen := make(map[string]struct{}, len(a)+len(b))
	for _, name := range a {
		seen[name] = struct{}{}
	}
	for _, name := range b {
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	return out
}

func (m *Mux) ActiveStreams() int {
	m.mu.Lock()
	inner := m.inner
	m.mu.Unlock()
	if sc, ok := inner.(interface{ ActiveStreams() int }); ok {
		return sc.ActiveStreams()
	}
	return 0
}

func (m *Mux) QueuedBytes() int64 {
	m.mu.Lock()
	inner := m.inner
	m.mu.Unlock()
	if qc, ok := inner.(interface{ QueuedBytes() int64 }); ok {
		return qc.QueuedBytes()
	}
	return 0
}

func (m *Mux) WalkLayers() []transport.Layer {
	m.mu.Lock()
	transports := append([]transport.Transport(nil), m.transports...)
	names := append([]string(nil), m.names...)
	inner := m.inner
	m.mu.Unlock()

	muxLayer := transport.Layer{
		Kind: "mux", Type: "bond",
		Snapshot: transport.Snapshot{Timestamp: time.Now()},
	}
	if tel, ok := inner.(transport.Telemetry); ok {
		for _, l := range tel.WalkLayers() {
			if l.Kind == "mux" {
				muxLayer.Snapshot = l.Snapshot
				muxLayer.Type = "bond"
				break
			}
		}
	}
	if conn := m.acquireConn(); conn != nil {

		muxLayer.Snapshot.UsefulAcked = conn.AckedBytes()
	}

	out := []transport.Layer{muxLayer}

	display := status.DisplayNames(names)
	for i, t := range transports {
		if t == nil || i >= len(names) {
			continue
		}
		tel, ok := t.(transport.Telemetry)
		if !ok {
			continue
		}
		kind := display[i]
		for _, l := range tel.WalkLayers() {
			if l.Kind != "pipe" {
				continue
			}

			l.Name = kind
			if l.Type == "" {
				l.Type = status.Canonical(names[i])
			}
			out = append(out, l)
		}
	}
	return out
}

var _ multiplexing.StreamMultiplexer = (*Mux)(nil)
var _ transport.Telemetry = (*Mux)(nil)
