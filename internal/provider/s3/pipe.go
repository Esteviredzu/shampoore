package s3

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/retry"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

const (
	RoleClient = "client"
	RoleServer = "server"
)

const (
	maxQueuedBytes = 16 << 20
	maxFetchWindow = 32
)

const (
	bucketTimeout     = 5 * time.Second
	cursorInitTimeout = 5 * time.Second
	stopFlushTimeout  = 2 * time.Second
)

var (
	RequestTimeout = 15 * time.Second

	DownloadSilenceLimit = 15 * time.Minute

	PurgeTimeout = 15 * time.Second

	IncompleteBatchGrace    = 30 * time.Second
	IncompleteBatchMaxTries = 20

	ExistingHistorySkipThreshold = 16
)

type Options struct {
	Config  Config
	Profile Profile

	Role string

	WritePrefix string
	ReadPrefix  string

	SessionID string

	Logger logging.ContextLogger

	Store Store
}

type Pipe struct {
	cfg     Config
	profile Profile
	logger  logging.ContextLogger
	store   Store

	role        string
	sessionID   string
	writePrefix string
	readPrefix  string
	retryKey    string

	mu      sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	started bool

	sendCh  chan uploadMsg
	recvCh  chan []byte
	space   chan struct{}
	deleteW chan struct{}
	jobs    chan *uploadJob
	deadCh  chan struct{}

	queuedBytes atomic.Int64

	netMu     sync.Mutex
	netCtx    context.Context
	netCancel context.CancelFunc

	headMu      sync.Mutex
	lastKey     string
	historyHead string
	initialized bool

	deferMu       sync.Mutex
	deferred      map[string]*deferredBatch
	pendingDelete map[string]struct{}
	deleteQueue   []string
	staleHistory  []string

	gapMu  sync.Mutex
	gapAt  time.Time
	gapKey uint64

	activeMu      sync.Mutex
	activeObjects map[string]struct{}

	ctr transport.Counters

	sawTraffic      atomic.Bool
	lastWrite       atomic.Int64
	lastDeliveredAt atomic.Int64

	lastFrameAt atomic.Int64

	uploads atomic.Int32

	seq atomic.Uint64
	rnd atomic.Uint64

	specEmpty atomic.Int32

	activityOrigin time.Time

	retryGate *retry.Gate

	healthMu     sync.Mutex
	listFailures int
	sendFailures int
	lastErrLog   time.Time
	degraded     atomic.Bool
	pollErrCh    chan error

	deadOnce sync.Once
	deadMu   sync.Mutex
	deadErr  error

	epoch atomic.Uint64

	idleCtl atomic.Pointer[idle.Controller]

	wg sync.WaitGroup
}

type uploadMsg struct {
	data []byte
	key  string
}

type uploadJob struct {
	data []byte
	key  string
	seq  uint64
	rnd  uint64
}

type deferredBatch struct {
	firstSeen time.Time
	attempts  int
}

func New(opts Options) (*Pipe, error) {
	profile := opts.Profile
	if profile.Name == "" {
		profile = DefaultProfile()
	}
	cfg := opts.Config
	if err := cfg.ValidateWith(profile); err != nil {
		return nil, err
	}
	if opts.Store == nil {
		store, err := NewStore(&cfg, profile)
		if err != nil {
			return nil, err
		}
		opts.Store = store
	}
	if opts.Role != RoleServer && opts.Role != RoleClient {
		return nil, fmt.Errorf("%s: unknown role %q", profile.nameOrDefault(), opts.Role)
	}
	writePrefix, readPrefix := opts.WritePrefix, opts.ReadPrefix
	if writePrefix == "" || readPrefix == "" {
		return nil, fmt.Errorf("%s: write and read prefixes are required", profile.nameOrDefault())
	}
	sessionID := strings.TrimSpace(opts.SessionID)
	if sessionID == "" {
		sessionID = cfg.TunnelID
	}

	p := &Pipe{
		cfg:           cfg,
		profile:       profile,
		logger:        opts.Logger,
		store:         opts.Store,
		role:          opts.Role,
		sessionID:     sessionID,
		writePrefix:   writePrefix,
		readPrefix:    readPrefix,
		sendCh:        make(chan uploadMsg, 1024),
		recvCh:        make(chan []byte, 4096),
		space:         make(chan struct{}, 1),
		deleteW:       make(chan struct{}, 1),
		jobs:          make(chan *uploadJob, maxInt(2, cfg.UploadWorkers*2)),
		deadCh:        make(chan struct{}),
		deferred:      make(map[string]*deferredBatch),
		pendingDelete: make(map[string]struct{}),
		activeObjects: make(map[string]struct{}),
		pollErrCh:     make(chan error, 1),
	}
	p.retryKey = profile.nameOrDefault() + "/" + cfg.Endpoint + "/" + cfg.Bucket
	if cfg.UserID != "" {
		p.retryKey += "/" + cfg.UserID
	}

	p.seq.Store(uint64(time.Now().UnixNano()))
	p.rnd.Store(uint64(rand.Int63()))
	return p, nil
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func (p *Pipe) SessionID() string { return p.sessionID }

func (p *Pipe) MaxMessageSize() int { return p.cfg.MaxFileSizeKB * 1024 }

func (p *Pipe) MaxObjectBytes() int { return p.cfg.MaxFileSizeKB * 1024 }

func (p *Pipe) maxObjectReadBytes() int64 {
	return int64(2*p.cfg.MaxFileSizeKB*1024 + 64)
}

func (p *Pipe) requestTimeout() time.Duration {
	if p.cfg.RequestTimeoutMs > 0 {
		return time.Duration(p.cfg.RequestTimeoutMs) * time.Millisecond
	}
	return RequestTimeout
}

func (p *Pipe) WalkLayers() []transport.Layer {
	return []transport.Layer{{
		Kind:     "pipe",
		Type:     p.profile.nameOrDefault(),
		Engine:   Engine,
		Snapshot: p.ctr.Snapshot(),
	}}
}

func (p *Pipe) SetIdleController(c *idle.Controller) {
	if p == nil {
		return
	}
	p.idleCtl.Store(c)
}

func (p *Pipe) idleController() *idle.Controller {
	if c := p.idleCtl.Load(); c != nil {
		return c
	}
	return idle.Current()
}

func (p *Pipe) idleState() idle.State { return p.idleController().State() }

func (p *Pipe) SetRetryGate(gate *retry.Gate) {
	if p == nil {
		return
	}
	p.retryGate = gate
}

func (p *Pipe) Degraded() bool { return p != nil && p.degraded.Load() }

func (p *Pipe) ResetPools() {
	if p == nil {
		return
	}
	p.closeIdleConnections()
}

func (p *Pipe) closeIdleConnections() {
	if p == nil || p.store == nil {
		return
	}
	p.store.CloseIdleConnections()
}

func (p *Pipe) NotifyNetworkChanged() {
	if p == nil {
		return
	}
	p.closeIdleConnections()
	p.netMu.Lock()
	if p.netCancel != nil {
		p.netCancel()
	}
	if p.ctx != nil && p.ctx.Err() == nil {
		p.netCtx, p.netCancel = context.WithCancel(p.ctx)
	}
	p.netMu.Unlock()
	poke(p.deleteW)
	poke(p.space)
}

func (p *Pipe) networkContext() context.Context {
	p.netMu.Lock()
	defer p.netMu.Unlock()
	if p.netCtx == nil {
		return context.Background()
	}
	return p.netCtx
}

func (p *Pipe) s3Context(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(p.networkContext(), d)
}

func (p *Pipe) pipeContext() context.Context {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ctx == nil {
		return stoppedContext
	}
	return p.ctx
}

var stoppedContext = func() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}()

func (p *Pipe) failSession(err error) {
	if err == nil {
		err = transport.ErrPipeReset
	}
	p.deadMu.Lock()
	if p.deadErr == nil {
		p.deadErr = fmt.Errorf("%w: %v", transport.ErrPipeReset, err)
	}
	p.deadMu.Unlock()
	if p.logger != nil {
		p.logger.Warn(p.profile.nameOrDefault(), ": session failed: ", err)
	}
	p.deadOnce.Do(func() { close(p.deadCh) })
}

func (p *Pipe) deadError() error {
	p.deadMu.Lock()
	defer p.deadMu.Unlock()
	if p.deadErr == nil {
		return transport.ErrPipeReset
	}
	return p.deadErr
}

func (p *Pipe) Start(ctx context.Context) error {
	p.mu.Lock()
	if p.started {
		p.mu.Unlock()
		return nil
	}
	p.mu.Unlock()

	p.closeIdleConnections()

	release, _, waitErr := p.retryGate.Acquire(ctx, p.retryKey)
	if waitErr != nil {
		return waitErr
	}
	startCtx, cancelStart := context.WithTimeout(ctx, bucketTimeout)
	bucketErr := p.ensureBucket(startCtx)
	cancelStart()
	release(bucketErr)
	if bucketErr != nil {
		return fmt.Errorf("%s: ensure bucket %q: %w", p.profile.nameOrDefault(), p.cfg.Bucket, bucketErr)
	}

	p.mu.Lock()
	if p.started {
		p.mu.Unlock()
		return nil
	}
	pipeCtx, cancel := context.WithCancel(ctx)
	p.ctx, p.cancel = pipeCtx, cancel
	p.netMu.Lock()
	if p.netCancel != nil {
		p.netCancel()
	}
	p.netCtx, p.netCancel = context.WithCancel(pipeCtx)
	p.netMu.Unlock()
	p.started = true
	p.deadCh = make(chan struct{})
	p.deadOnce = sync.Once{}
	p.deadMu.Lock()
	p.deadErr = nil
	p.deadMu.Unlock()
	p.epoch.Add(1)
	p.activeMu.Lock()
	p.activeObjects = make(map[string]struct{})
	p.activeMu.Unlock()

	p.headMu.Lock()
	p.lastKey = ""
	p.historyHead = ""
	p.initialized = false
	p.headMu.Unlock()

	p.deferMu.Lock()
	p.deferred = make(map[string]*deferredBatch)
	p.pendingDelete = make(map[string]struct{})
	p.deleteQueue = nil
	p.staleHistory = nil
	p.deferMu.Unlock()

	p.sawTraffic.Store(false)
	p.queuedBytes.Store(0)
	p.specEmpty.Store(0)
	p.lastFrameAt.Store(0)
	p.gapMu.Lock()
	p.gapAt = time.Time{}
	p.gapKey = 0
	p.gapMu.Unlock()
	p.wg.Add(1)
	p.mu.Unlock()

	cursorCtx, cancelCursor := context.WithTimeout(ctx, cursorInitTimeout)
	cursorRelease, _, cursorWaitErr := p.retryGate.Acquire(ctx, p.retryKey)
	if cursorWaitErr != nil {
		cancelCursor()
		p.abortStart()
		return cursorWaitErr
	}
	_, cursorErr := p.initializeReadCursor(cursorCtx)
	if cursorErr != nil && p.logger != nil {
		p.logger.Warn(p.profile.nameOrDefault(), ": read cursor init failed; will retry on the first poll: ", cursorErr)
	}

	p.initializeWriteSeq(cursorCtx)
	cancelCursor()
	cursorRelease(cursorErr)

	p.mu.Lock()
	if pipeCtx.Err() != nil || !p.started {
		p.started = false
		p.mu.Unlock()
		p.wg.Done()
		return nil
	}

	if p.role == RoleServer {
		p.wg.Add(1)
		go p.purgeStale(pipeCtx)
	}

	p.wg.Add(3)
	go p.receiveLoop(pipeCtx)
	go p.writerLoop(pipeCtx)
	go p.deleteLoop(pipeCtx)

	for i := 0; i < p.cfg.UploadWorkers; i++ {
		p.wg.Add(1)
		go p.uploadWorker(pipeCtx)
	}

	if p.sweeperEnabled() {
		p.wg.Add(1)
		go p.sweepLoop(pipeCtx)
	}

	p.wg.Add(1)
	go p.watchIdleChanges(pipeCtx)
	p.wg.Done()
	p.mu.Unlock()

	if p.logger != nil {
		p.logger.Info(p.profile.nameOrDefault(), ": pipe started (write=", p.writePrefix,
			", read=", p.readPrefix, ", upload_workers=", p.cfg.UploadWorkers,
			", fetch_workers=", p.cfg.FetchWorkers, ")")
	}
	return nil
}

func (p *Pipe) abortStart() {
	p.mu.Lock()
	if p.started {
		p.started = false
		p.wg.Done()
	}
	p.mu.Unlock()
}

func (p *Pipe) Stop(ctx context.Context) error {
	p.mu.Lock()
	if !p.started {
		p.mu.Unlock()
		return nil
	}
	p.started = false
	cancel := p.cancel
	p.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	p.netMu.Lock()
	if p.netCancel != nil {
		p.netCancel()
	}
	p.netMu.Unlock()
	p.wg.Wait()
	return nil
}

func (p *Pipe) watchIdleChanges(ctx context.Context) {
	defer p.wg.Done()
	changes := p.idleController().Changes()
	for {
		select {
		case <-ctx.Done():
			return
		case <-p.deadCh:
			return
		case <-changes:
			changes = p.idleController().Changes()
			poke(p.deleteW)
		}
	}
}

func (p *Pipe) SendMessage(ctx context.Context, data []byte, _ string) error {
	if len(data) == 0 {
		return nil
	}
	if p.Degraded() {
		return fmt.Errorf("%w: %s: pipe degraded", transport.ErrPipeReset, p.profile.nameOrDefault())
	}
	pipeCtx := p.pipeContext()
	if pipeCtx.Err() != nil {
		return transport.ErrPipeReset
	}
	cp := make([]byte, len(data))
	copy(cp, data)

	for p.queuedBytes.Load() >= maxQueuedBytes {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-pipeCtx.Done():
			return transport.ErrPipeReset
		case <-p.deadCh:
			return p.deadError()
		case <-p.space:
		}
	}

	select {
	case p.sendCh <- uploadMsg{data: cp}:
		p.queuedBytes.Add(int64(len(cp)))
		p.lastWrite.Store(time.Now().UnixNano())
		p.idleController().Observe(int64(len(cp)), 0)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-pipeCtx.Done():
		return transport.ErrPipeReset
	case <-p.deadCh:
		return p.deadError()
	}
}

func (p *Pipe) ReceiveMessage(ctx context.Context) ([]byte, error) {
	pipeCtx := p.pipeContext()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-pipeCtx.Done():
		return nil, transport.ErrPipeReset
	case <-p.deadCh:
		return nil, p.deadError()
	case err := <-p.pollErrCh:
		return nil, err
	case data, ok := <-p.recvCh:
		if !ok {
			return nil, io.EOF
		}
		p.idleController().Observe(0, int64(len(data)))
		return data, nil
	}
}

func (p *Pipe) DeleteMessage(ctx context.Context, key string) error {
	if key == "" {
		return nil
	}
	full := key
	if !strings.HasPrefix(key, p.writePrefix) {
		full = p.writePrefix + key
	}
	reqCtx, cancel := context.WithTimeout(ctx, p.requestTimeout())
	defer cancel()
	return p.store.RemoveObjects(reqCtx, p.cfg.Bucket, []string{full})
}

func (p *Pipe) ResetReadHead() { p.rewindReadHead() }

func (p *Pipe) rescanReadHead() { p.rewindReadHead() }

func (p *Pipe) rewindReadHead() {
	p.headMu.Lock()
	p.lastKey = p.historyHead
	p.headMu.Unlock()

	p.deferMu.Lock()
	p.deferred = make(map[string]*deferredBatch)
	p.deferMu.Unlock()

	poke(p.deleteW)
}

func (p *Pipe) PurgeWritePrefix(ctx context.Context) {
	if err := p.purgeWritePrefix(ctx); err != nil && ctx.Err() == nil && p.logger != nil {
		p.logger.Debug(p.profile.nameOrDefault(), ": purge ", p.writePrefix, ": ", err)
	}
}

func (p *Pipe) purgeWritePrefix(ctx context.Context) error {
	objects, err := p.store.ListObjects(ctx, p.cfg.Bucket, ListOptions{Prefix: p.writePrefix, MaxKeys: 4000})
	if err != nil && len(objects) == 0 {
		return err
	}
	p.activeMu.Lock()
	active := make(map[string]struct{}, len(p.activeObjects))
	for key := range p.activeObjects {
		active[key] = struct{}{}
	}
	p.activeMu.Unlock()
	keys := make([]string, 0, len(objects))
	for _, obj := range objects {
		if _, protected := active[obj.Key]; protected {
			continue
		}
		keys = append(keys, obj.Key)
	}
	for len(keys) > 0 {
		n := p.cfg.DeleteBatch
		if n > len(keys) {
			n = len(keys)
		}
		if err := p.store.RemoveObjects(ctx, p.cfg.Bucket, keys[:n]); err != nil && !IsMissing(err) {
			if p.logger != nil {
				p.logger.Warn(p.profile.nameOrDefault(), ": purge objects: ", err)
			}
		}
		keys = keys[n:]
	}
	return nil
}

func (p *Pipe) purgeStale(ctx context.Context) {
	defer p.wg.Done()
	purgeCtx, cancel := context.WithTimeout(ctx, PurgeTimeout)
	defer cancel()
	if err := p.purgeWritePrefix(purgeCtx); err != nil && ctx.Err() == nil && p.logger != nil {
		p.logger.Debug(p.profile.nameOrDefault(), ": background purge ", p.writePrefix, ": ", err)
	}
}

func (p *Pipe) ensureBucket(ctx context.Context) error {
	exists, err := p.store.BucketExists(ctx, p.cfg.Bucket)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	return p.store.MakeBucket(ctx, p.cfg.Bucket)
}

func (p *Pipe) nextSeq() uint64 {
	return p.seq.Add(1)
}

func (p *Pipe) nextRand() uint64 {
	return uint64(rand.Int63()) ^ p.rnd.Add(0x9E3779B97F4A7C15)
}

func (p *Pipe) markActive(key string) {
	p.activeMu.Lock()
	p.activeObjects[key] = struct{}{}
	p.activeMu.Unlock()
}

func (p *Pipe) clearActive(key string) {
	p.activeMu.Lock()
	delete(p.activeObjects, key)
	p.activeMu.Unlock()
}

func (p *Pipe) active(key string) bool {
	p.activeMu.Lock()
	_, ok := p.activeObjects[key]
	p.activeMu.Unlock()
	return ok
}

func poke(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

var _ transport.Pipe = (*Pipe)(nil)
var _ transport.Telemetry = (*Pipe)(nil)

var (
	_ interface{ Degraded() bool }                     = (*Pipe)(nil)
	_ interface{ NotifyNetworkChanged() }              = (*Pipe)(nil)
	_ interface{ SetIdleController(*idle.Controller) } = (*Pipe)(nil)
	_ interface{ ResetPools() }                        = (*Pipe)(nil)
)
