package silo

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand"
	mrand "math/rand/v2"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/net/stealth"
	"github.com/Esteviredzu/shampoore/internal/net/utlsdial"
	"github.com/Esteviredzu/shampoore/internal/retry"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

type objectStore interface {
	BucketExists(ctx context.Context, bucket string) (bool, error)
	MakeBucket(ctx context.Context, bucket string, opts minio.MakeBucketOptions) error
	PutObject(ctx context.Context, bucket, object string, reader io.Reader, size int64, opts minio.PutObjectOptions) (minio.UploadInfo, error)
	GetObject(ctx context.Context, bucket, object string, opts minio.GetObjectOptions) (io.ReadCloser, error)
	RemoveObject(ctx context.Context, bucket, object string, opts minio.RemoveObjectOptions) error
	ListObjects(ctx context.Context, bucket string, opts minio.ListObjectsOptions) <-chan minio.ObjectInfo
}

type minioStore struct {
	client    *minio.Client
	transport interface{ CloseIdleConnections() }
}

func (s *minioStore) BucketExists(ctx context.Context, bucket string) (bool, error) {
	return s.client.BucketExists(ctx, bucket)
}

func (s *minioStore) MakeBucket(ctx context.Context, bucket string, opts minio.MakeBucketOptions) error {
	return s.client.MakeBucket(ctx, bucket, opts)
}

func (s *minioStore) PutObject(ctx context.Context, bucket, object string, reader io.Reader, size int64, opts minio.PutObjectOptions) (minio.UploadInfo, error) {
	return s.client.PutObject(ctx, bucket, object, reader, size, opts)
}

func (s *minioStore) GetObject(ctx context.Context, bucket, object string, opts minio.GetObjectOptions) (io.ReadCloser, error) {
	return s.client.GetObject(ctx, bucket, object, opts)
}

func (s *minioStore) RemoveObject(ctx context.Context, bucket, object string, opts minio.RemoveObjectOptions) error {
	return s.client.RemoveObject(ctx, bucket, object, opts)
}

func (s *minioStore) ListObjects(ctx context.Context, bucket string, opts minio.ListObjectsOptions) <-chan minio.ObjectInfo {
	return s.client.ListObjects(ctx, bucket, opts)
}

func (s *minioStore) CloseIdleConnections() {
	if s != nil && s.transport != nil {
		s.transport.CloseIdleConnections()
	}
}

func newS3Transport(cfg *Config) http.RoundTripper {
	sess := stealth.NewSession(stealth.SessionConfig{Profile: utlsdial.Profile(strings.TrimSpace(cfg.UTLSProfile))})
	base := utlsdial.NewHTTP1TransportFP(sess.Fingerprint())
	base.DisableCompression = true
	return sess.SDKTransport(base, stealth.SDKTransportOptions{
		UserAgent:                   sess.Meta().UserAgent,
		DisableCompression:          true,
		SuppressUserAgentSubstrings: []string{"minio-go", "minio"},
	})
}

type sharedStoreKey struct {
	endpoint string
	access   string
	secret   string
	profile  string
}

var (
	sharedStoreMu sync.Mutex
	sharedStores  = map[sharedStoreKey]*minioStore{}
)

const maxSharedStores = 64

func newMinioStore(cfg *Config) (*minioStore, error) {
	key := sharedStoreKey{
		endpoint: strings.TrimSpace(cfg.Endpoint),
		access:   cfg.AccessKey,
		secret:   cfg.SecretKey,
		profile:  strings.TrimSpace(cfg.UTLSProfile),
	}
	sharedStoreMu.Lock()
	defer sharedStoreMu.Unlock()
	if store, ok := sharedStores[key]; ok && store != nil {
		return store, nil
	}
	if len(sharedStores) >= maxSharedStores {
		for k, old := range sharedStores {
			old.CloseIdleConnections()
			delete(sharedStores, k)
		}
	}
	store, err := newOwnMinioStore(cfg)
	if err != nil {
		return nil, err
	}
	sharedStores[key] = store
	return store, nil
}

func newOwnMinioStore(cfg *Config) (*minioStore, error) {
	tr := newS3Transport(cfg)
	cl, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:     credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure:    cfg.UseSSL,
		Transport: tr,
	})
	if err != nil {
		return nil, fmt.Errorf("silo: create client: %w", err)
	}
	return &minioStore{client: cl, transport: tr.(interface{ CloseIdleConnections() })}, nil
}

type Pipe struct {
	cfg    *Config
	logger logging.ContextLogger
	store  objectStore
	role   string

	writePrefix string
	readPrefix  string

	mu      sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	started bool

	sendCh chan uploadMsg
	recvCh chan []byte

	wake chan struct{}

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
	staleHistory  []string

	ctr transport.Counters
	wg  sync.WaitGroup

	sawTraffic atomic.Bool

	lastWrite atomic.Int64

	lastDeliveredAt atomic.Int64
	activityOrigin  time.Time

	retryGate *retry.Gate
	retryKey  string

	healthMu     sync.Mutex
	listFailures int
	sendFailures int
	lastErrLog   time.Time
	degraded     atomic.Bool
	pollErrCh    chan error

	deadOnce      sync.Once
	deadCh        chan struct{}
	deadMu        sync.Mutex
	deadErr       error
	activeMu      sync.Mutex
	activeObjects map[string]struct{}
	epoch         atomic.Uint64
	pollWake      chan struct{}

	idleCtl atomic.Pointer[idle.Controller]
}

type listedObject struct {
	key      string
	size     int64
	modified time.Time
}

type deferredBatch struct {
	firstSeen time.Time
	attempts  int
}

var (
	incompleteBatchGrace    = 30 * time.Second
	incompleteBatchMaxTries = 20
)

var (
	errBatchIncomplete = errors.New("incomplete batch")
	errBatchCorrupt    = errors.New("corrupt batch")
)

const maxBatchMessageSize = 64 << 20

func parseBatch(data []byte, maxMessage int) ([][]byte, error) {
	if len(data) == 0 {
		return nil, errBatchIncomplete
	}
	messages := make([][]byte, 0, 8)
	offset := 0
	for offset < len(data) {
		if offset+4 > len(data) {
			return nil, errBatchIncomplete
		}
		msgLen := int(binary.BigEndian.Uint32(data[offset : offset+4]))
		offset += 4
		if msgLen <= 0 {
			return nil, errBatchCorrupt
		}
		if maxMessage > 0 && msgLen > maxMessage {
			return nil, errBatchCorrupt
		}
		if offset+msgLen > len(data) {
			return nil, errBatchIncomplete
		}
		messages = append(messages, data[offset:offset+msgLen])
		offset += msgLen
	}
	if len(messages) == 0 {
		return nil, errBatchIncomplete
	}
	return messages, nil
}

type uploadMsg struct {
	data []byte
	done chan error
}

func resolveUpload(msg uploadMsg, err error) {
	if msg.done == nil {
		return
	}
	select {
	case msg.done <- err:
	default:
	}
}

const stopFlushTimeout = 2 * time.Second

const bucketTimeout = 5 * time.Second

const cursorInitTimeout = 5 * time.Second

var s3RequestTimeout = 15 * time.Second

var downloadSilenceLimit = 15 * time.Minute

var pendingDeleteInterval = 500 * time.Millisecond

var purgeTimeout = 15 * time.Second

func NewPipe(cfg *Config, role string, logger logging.ContextLogger) (*Pipe, error) {
	store, err := newMinioStore(cfg)
	if err != nil {
		return nil, err
	}
	return newPipeWithStore(cfg, role, logger, store)
}

func ensureBucket(ctx context.Context, store objectStore, bucket string) error {
	exists, err := store.BucketExists(ctx, bucket)
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	if err := store.MakeBucket(ctx, bucket, minio.MakeBucketOptions{}); err != nil {
		resp := minio.ToErrorResponse(err)
		if resp.Code == "BucketAlreadyOwnedByYou" || resp.Code == "BucketAlreadyExists" {
			return nil
		}

		if exists, checkErr := store.BucketExists(ctx, bucket); checkErr == nil && exists {
			return nil
		}
		return err
	}
	return nil
}

func newPipeWithStore(cfg *Config, role string, logger logging.ContextLogger, store objectStore) (*Pipe, error) {
	writePrefix, readPrefix := buildPrefixes(cfg, role)
	key := "silo/" + cfg.Endpoint + "/" + cfg.Bucket
	if cfg.UserID != "" {
		key += "/" + cfg.UserID
	}
	return &Pipe{
		cfg:           cfg,
		retryKey:      key,
		logger:        logger,
		store:         store,
		role:          role,
		writePrefix:   writePrefix,
		readPrefix:    readPrefix,
		sendCh:        make(chan uploadMsg, 4096),
		recvCh:        make(chan []byte, 4096),
		wake:          make(chan struct{}, 1),
		deferred:      make(map[string]*deferredBatch),
		pendingDelete: make(map[string]struct{}),
		deadCh:        make(chan struct{}),
		activeObjects: make(map[string]struct{}),
		pollWake:      make(chan struct{}, 1),
		pollErrCh:     make(chan error, 1),
	}, nil
}

var stoppedContext = func() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}()

func (p *Pipe) pipeContext() context.Context {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ctx == nil {
		return stoppedContext
	}
	return p.ctx
}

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
		p.logger.Warn("silo: session failed: ", err)
	}
	p.deadOnce.Do(func() { close(p.deadCh) })
}

func (p *Pipe) Degraded() bool { return p != nil && p.degraded.Load() }

func (p *Pipe) noteListError(err error) {
	p.noteError("list objects", true, err)
}

func (p *Pipe) noteSendError(err error) {
	p.noteError("put object", false, err)
}

func (p *Pipe) noteError(kind string, list bool, err error) {
	if err == nil {
		err = transport.ErrPipeReset
	}
	p.healthMu.Lock()
	if list {
		p.listFailures++
	} else {
		p.sendFailures++
	}
	logNow := p.lastErrLog.IsZero() || time.Since(p.lastErrLog) >= listErrorLogInterval
	if logNow {
		p.lastErrLog = time.Now()
	}
	degraded := p.listFailures >= listErrorDegradeAfter || p.sendFailures >= listErrorDegradeAfter
	p.healthMu.Unlock()
	p.degraded.Store(degraded)
	if logNow && p.logger != nil {
		p.logger.Warn("silo: ", kind, " under ", p.readPrefix, ": ", err)
	}
	if list && degraded {
		p.signalPollError(err)
	}
}

func (p *Pipe) noteSuccess(list bool) {
	p.healthMu.Lock()
	if list {
		p.listFailures = 0
	} else {
		p.sendFailures = 0
	}
	degraded := p.listFailures >= listErrorDegradeAfter || p.sendFailures >= listErrorDegradeAfter
	p.healthMu.Unlock()
	p.degraded.Store(degraded)
	if !degraded {
		p.drainPollError()
	}
}

func (p *Pipe) signalPollError(err error) {
	if err == nil {
		err = transport.ErrPipeReset
	}
	wrapped := fmt.Errorf("%w: silo: list objects: %v", transport.ErrPipeReset, err)
	select {
	case p.pollErrCh <- wrapped:
	default:
	}
}

func (p *Pipe) drainPollError() {
	for {
		select {
		case <-p.pollErrCh:
		default:
			return
		}
	}
}

func (p *Pipe) deadError() error {
	p.deadMu.Lock()
	defer p.deadMu.Unlock()
	if p.deadErr == nil {
		return transport.ErrPipeReset
	}
	return p.deadErr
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

func (p *Pipe) pollDelayFor(current time.Duration) time.Duration {
	if current < 0 {
		current = 0
	}
	switch p.idleState() {
	case idle.Idle:
		if idlePollDelay > current {
			return idlePollDelay
		}
	case idle.DeepIdle:
		if deepIdlePollDelay > current {
			return deepIdlePollDelay
		}
	}
	return current
}

func (p *Pipe) rescanEvery() time.Duration {
	switch p.idleState() {
	case idle.Idle:
		if idleRescanDelay > idleRescanInterval {
			return idleRescanDelay
		}
	case idle.DeepIdle:
		if deepIdleRescan > idleRescanInterval {
			return deepIdleRescan
		}
	}
	return idleRescanInterval
}

func (p *Pipe) deleteEvery() time.Duration {
	if p.idleState() >= idle.Idle {
		if idleDeleteInterval > pendingDeleteInterval {
			return idleDeleteInterval
		}
	}
	return pendingDeleteInterval
}

func (p *Pipe) SetRetryGate(gate *retry.Gate) {
	if p == nil {
		return
	}
	p.retryGate = gate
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
	bucketErr := ensureBucket(startCtx, p.store, p.cfg.Bucket)
	cancelStart()
	release(bucketErr)
	if bucketErr != nil {
		return fmt.Errorf("silo: ensure bucket %q: %w", p.cfg.Bucket, bucketErr)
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

	p.wg.Add(1)
	p.mu.Unlock()

	p.headMu.Lock()
	p.lastKey = ""
	p.historyHead = ""
	p.initialized = false
	p.headMu.Unlock()
	p.sawTraffic.Store(false)

	cursorCtx, cancelCursor := context.WithTimeout(ctx, cursorInitTimeout)
	cursorRelease, _, cursorWaitErr := p.retryGate.Acquire(ctx, p.retryKey)
	if cursorWaitErr != nil {
		cancelCursor()
		p.mu.Lock()
		if p.started {
			p.started = false
			p.wg.Done()
		}
		p.mu.Unlock()
		return cursorWaitErr
	}
	_, cursorErr := p.initializeReadCursor(cursorCtx)
	cancelCursor()
	cursorRelease(cursorErr)
	if cursorErr != nil && p.logger != nil {
		p.logger.Warn("silo: read cursor init failed; will retry on the first poll: ", cursorErr)
	}

	p.mu.Lock()
	if pipeCtx.Err() != nil || !p.started {
		p.started = false
		p.mu.Unlock()
		p.wg.Done()
		return nil
	}
	if p.role == "server" {
		p.wg.Add(1)
		go p.purgeStale(pipeCtx)
	}

	p.wg.Add(3)
	go p.receiveLoop(pipeCtx)
	go p.sendLoop(pipeCtx)
	go p.deleteLoop(pipeCtx)
	p.wg.Add(1)
	go p.watchIdleChanges(pipeCtx)
	p.wg.Done()
	p.mu.Unlock()

	if p.logger != nil {
		p.logger.Info("silo: pipe started (write=", p.writePrefix, ", read=", p.readPrefix, ")")
	}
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
			select {
			case p.pollWake <- struct{}{}:
			default:
			}
		}
	}
}

func (p *Pipe) ResetReadHead() {
	p.rewindReadHead(true)
}

func (p *Pipe) rescanReadHead() {
	p.rewindReadHead(false)
}

func (p *Pipe) rewindReadHead(_ bool) {
	p.headMu.Lock()
	p.lastKey = p.historyHead
	p.headMu.Unlock()

	p.deferMu.Lock()
	p.deferred = make(map[string]*deferredBatch)
	p.deferMu.Unlock()

	select {
	case p.wake <- struct{}{}:
	default:
	}
	select {
	case p.pollWake <- struct{}{}:
	default:
	}
}

func (p *Pipe) PurgeWritePrefix(ctx context.Context) {
	if err := p.purgeWritePrefix(ctx); err != nil && ctx.Err() == nil && p.logger != nil {
		p.logger.Debug("silo: purge ", p.writePrefix, ": ", err)
	}
}

func (p *Pipe) purgeWritePrefix(ctx context.Context) error {
	objectCh := p.store.ListObjects(ctx, p.cfg.Bucket, minio.ListObjectsOptions{
		Prefix:    p.writePrefix,
		Recursive: true,
	})
	var keys []string
	p.activeMu.Lock()
	active := make(map[string]struct{}, len(p.activeObjects))
	for key := range p.activeObjects {
		active[key] = struct{}{}
	}
	p.activeMu.Unlock()
	for object := range objectCh {
		if object.Err != nil {
			if ctx.Err() == nil {
				p.logger.Warn("silo: list objects under ", p.writePrefix, ": ", object.Err)
			}
			continue
		}
		if _, protected := active[object.Key]; !protected {
			keys = append(keys, object.Key)
		}
	}
	for _, key := range keys {
		if err := p.store.RemoveObject(ctx, p.cfg.Bucket, key, minio.RemoveObjectOptions{}); err != nil &&
			!isMissingObject(err) {
			if p.logger != nil {
				p.logger.Warn("silo: purge object ", key, ": ", err)
			}
		}
	}
	return nil
}

func (p *Pipe) purgeStale(ctx context.Context) {
	defer p.wg.Done()
	purgeCtx, cancel := context.WithTimeout(ctx, purgeTimeout)
	defer cancel()
	if err := p.purgeWritePrefix(purgeCtx); err != nil && ctx.Err() == nil {
		p.logger.Debug("silo: background purge ", p.writePrefix, ": ", err)
	}
}

func (p *Pipe) deleteLoop(ctx context.Context) {
	defer p.wg.Done()

	stealth.RunJitterLoopWakeDynamic(ctx, func() stealth.JitterSpec {
		base := p.deleteEvery()
		return stealth.JitterSpec{Base: base, Spread: 0.2, Min: base * 4 / 5, Max: base}
	}, p.pollWake, func(ctx context.Context) bool {
		select {
		case <-p.deadCh:
			return false
		default:
		}
		p.retryPendingDeletes(ctx)
		return true
	})
}

func (p *Pipe) flushDeletes(ctx context.Context) {
	p.deferMu.Lock()
	keys := make([]string, 0, len(p.pendingDelete))
	for key := range p.pendingDelete {
		keys = append(keys, key)
	}
	p.deferMu.Unlock()
	if len(keys) == 0 {
		return
	}
	for _, key := range keys {
		if ctx.Err() != nil {
			return
		}
		keyCtx, cancel := context.WithTimeout(ctx, s3RequestTimeout)
		ok := p.removeObject(keyCtx, key)
		cancel()
		if !ok {
			continue
		}
		p.deferMu.Lock()
		delete(p.pendingDelete, key)
		p.deferMu.Unlock()
	}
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

func (p *Pipe) SessionID() string { return p.cfg.TunnelID }

func (p *Pipe) NotifyNetworkChanged() {
	if p == nil {
		return
	}
	if closer, ok := p.store.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
	p.netMu.Lock()
	if p.netCancel != nil {
		p.netCancel()
	}
	if p.ctx != nil && p.ctx.Err() == nil {
		p.netCtx, p.netCancel = context.WithCancel(p.ctx)
	}
	p.netMu.Unlock()
	select {
	case p.pollWake <- struct{}{}:
	default:
	}
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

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
	if closer, ok := p.store.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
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

func (p *Pipe) MaxMessageSize() int { return p.cfg.MaxFileSizeKB * 1024 }

func (p *Pipe) maxObjectReadBytes() int64 {
	return int64(2*p.cfg.MaxFileSizeKB*1024 + 64)
}

func (p *Pipe) WalkLayers() []transport.Layer {
	return []transport.Layer{{Kind: "pipe", Type: "silo", Engine: "sobj", Snapshot: p.ctr.Snapshot()}}
}

func (p *Pipe) SendMessage(ctx context.Context, data []byte, _ string) error {
	if len(data) == 0 {
		return nil
	}
	if p.Degraded() {
		return fmt.Errorf("%w: silo: pipe degraded", transport.ErrPipeReset)
	}
	pipeCtx := p.pipeContext()
	cp := make([]byte, len(data))
	copy(cp, data)

	msg := uploadMsg{data: cp, done: make(chan error, 1)}
	select {
	case p.sendCh <- msg:
		p.lastWrite.Store(time.Now().UnixNano())

		p.idleController().Observe(int64(len(cp)), 0)
		select {
		case p.pollWake <- struct{}{}:
		default:
		}
	case <-ctx.Done():
		return ctx.Err()
	case <-pipeCtx.Done():
		return transport.ErrPipeReset
	case <-p.deadCh:
		return p.deadError()
	}

	select {
	case err := <-msg.done:
		return err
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
	return p.store.RemoveObject(ctx, p.cfg.Bucket, p.writePrefix+key, minio.RemoveObjectOptions{})
}

func (p *Pipe) sendLoop(ctx context.Context) {
	defer p.wg.Done()

	minB := p.cfg.MinFileSizeKB * 1024
	maxB := p.cfg.MaxFileSizeKB * 1024
	flushBase := time.Duration(p.cfg.FlushMs) * time.Millisecond
	flushDur := stealth.Jitter(stealth.JitterSpec{Base: flushBase, Spread: 0.2, Min: flushBase, Max: flushBase + flushBase/4})

	targetSize := rand.Intn(maxB-minB+1) + minB

	buffer := make([]byte, 0, targetSize)
	var pending []uploadMsg
	timer := time.NewTimer(flushDur)
	defer timer.Stop()

	flush := func(sendCtx context.Context) {
		if len(buffer) == 0 {
			for _, msg := range pending {
				resolveUpload(msg, nil)
			}
			pending = nil
			return
		}
		err := p.upload(sendCtx, buffer)
		for _, msg := range pending {
			resolveUpload(msg, err)
		}
		pending = nil
		buffer = buffer[:0]
		targetSize = rand.Intn(maxB-minB+1) + minB
		flushDur = stealth.Jitter(stealth.JitterSpec{Base: flushBase, Spread: 0.2, Min: flushBase, Max: flushBase + flushBase/4})
	}

	defer func() {
		for _, msg := range pending {
			resolveUpload(msg, transport.ErrPipeReset)
		}
	}()

	for {
		select {
		case <-ctx.Done():

			flushCtx, cancel := context.WithTimeout(context.Background(), stopFlushTimeout)
			flush(flushCtx)
			cancel()
			return
		case <-p.deadCh:

			return
		case msg := <-p.sendCh:
			emptyBuffer := len(buffer) == 0
			var hdr [4]byte
			binary.BigEndian.PutUint32(hdr[:], uint32(len(msg.data)))
			buffer = append(buffer, hdr[:]...)
			buffer = append(buffer, msg.data...)
			pending = append(pending, msg)

			if emptyBuffer {

				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				next := flushDur
				if len(p.sendCh) == 0 {

					next = 0
				}
				timer.Reset(next)
			}

			if len(buffer) >= targetSize {
				flush(ctx)
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}

				timer.Reset(flushDur)
			}
		case <-timer.C:
			flush(ctx)
			timer.Reset(flushDur)
		}
	}
}

func (p *Pipe) upload(_ context.Context, buf []byte) error {
	objName := fmt.Sprintf("msg_%d_%d", time.Now().UnixNano(), rand.Int63())
	fullKey := p.writePrefix + objName
	epoch := p.epoch.Load()
	p.activeMu.Lock()
	p.activeObjects[fullKey] = struct{}{}
	p.activeMu.Unlock()
	uploaded := false
	defer func() {
		if !uploaded && p.epoch.Load() == epoch {
			p.activeMu.Lock()
			delete(p.activeObjects, fullKey)
			p.activeMu.Unlock()
		}
	}()

	reqCtx, cancel := p.s3Context(s3RequestTimeout)
	defer cancel()
	_, err := p.store.PutObject(reqCtx, p.cfg.Bucket, fullKey, bytes.NewReader(buf), int64(len(buf)), minio.PutObjectOptions{
		ContentType: "application/octet-stream",
	})
	if err != nil {
		p.noteSendError(err)
		return fmt.Errorf("silo: put object: %w", err)
	}
	p.noteSuccess(false)
	uploaded = true

	p.ctr.NetworkSent.Add(int64(len(buf)))
	p.ctr.MessagesSent.Add(1)
	p.lastWrite.Store(time.Now().UnixNano())
	return nil
}

var quietPollAfter = 5 * time.Second

var pollBurstPolls = 6

const pollBurstFloor = 25 * time.Millisecond

const (
	listErrorBackoffBase  = 500 * time.Millisecond
	listErrorBackoffMax   = 15 * time.Second
	listErrorLogInterval  = 15 * time.Second
	listErrorDegradeAfter = 3
)

var idleRescanInterval = 2 * time.Second

const (
	idlePollDelay      = 2 * time.Second
	deepIdlePollDelay  = 10 * time.Second
	idleRescanDelay    = 30 * time.Second
	deepIdleRescan     = 60 * time.Second
	idleDeleteInterval = 10 * time.Second
)

func nextPollDelay(cur, base, max time.Duration) time.Duration {
	if base <= 0 {
		base = 10 * time.Millisecond
	}
	if max < base {
		max = base
	}
	if cur < base {
		cur = base
	}
	cur *= 2
	if cur > max {
		cur = max
	}
	return cur
}

func (p *Pipe) quietFor(now time.Time) time.Duration {
	last := p.activityOrigin
	if t := p.lastWrite.Load(); t != 0 {
		if v := time.Unix(0, t); v.After(last) {
			last = v
		}
	}
	if t := p.lastDeliveredAt.Load(); t != 0 {
		if v := time.Unix(0, t); v.After(last) {
			last = v
		}
	}
	if last.IsZero() {
		return 0
	}
	return now.Sub(last)
}

func (p *Pipe) receiveLoop(ctx context.Context) {
	defer p.wg.Done()

	base := time.Duration(p.cfg.PollIntervalMs) * time.Millisecond
	if base <= 0 {
		base = time.Duration(defaultPollIntervalMs) * time.Millisecond
	}

	if base > time.Duration(maxPollIntervalMs)*time.Millisecond {
		base = time.Duration(maxPollIntervalMs) * time.Millisecond
	}
	if base < time.Duration(minAllowedPollIntervalMs)*time.Millisecond {
		base = time.Duration(minAllowedPollIntervalMs) * time.Millisecond
	}
	delay := base
	errorDelay := time.Duration(0)
	inError := false
	lastProgress := time.Now()
	sawTraffic := p.sawTraffic.Load()
	burst := 0
	p.activityOrigin = lastProgress

	poll := func() bool {
		if p.idleHead(lastProgress) {
			p.rescanReadHead()
		}
		if p.idleState() == idle.DeepIdle && !sawTraffic && p.pendingDeleteEmpty() && !inError && !p.Degraded() {

			return true
		}

		release := func(error) {}
		if inError {
			var waitErr error
			release, _, waitErr = p.retryGate.Acquire(ctx, p.retryKey)
			if waitErr != nil {
				return false
			}
		}
		delivered, err := p.pollOnce(ctx)
		release(err)
		if err != nil {
			if ctx.Err() != nil {
				return false
			}
			p.noteListError(err)
			inError = true
			if errorDelay <= 0 {
				errorDelay = listErrorBackoffBase
			} else {
				errorDelay = nextPollDelay(errorDelay, listErrorBackoffBase, listErrorBackoffMax)
			}

			delay = errorDelay + time.Duration(mrand.Int64N(int64(errorDelay/2)+1))
			return true
		}
		if !inError {
			p.retryGate.Stable(p.retryKey)
		}
		p.noteSuccess(true)
		inError = false
		errorDelay = 0
		if delivered > 0 {
			sawTraffic = true

			delay = 0
			lastProgress = time.Now()
			burst = pollBurstPolls
			return true
		}

		if burst > 0 {
			burst--
			delay = pollBurstFloor
		} else {
			delay = base
			if p.quietFor(time.Now()) >= quietPollAfter {
				delay = nextPollDelay(delay, base, time.Duration(maxPollIntervalMs)*time.Millisecond)
			}
		}
		if sawTraffic && downloadSilenceLimit > 0 && time.Since(lastProgress) >= downloadSilenceLimit {
			p.failSession(fmt.Errorf("silo: downlink silent for %s", downloadSilenceLimit))
			return false
		}
		return true
	}

	stealth.RunJitterLoopWakeDynamic(ctx, func() stealth.JitterSpec {
		if inError {
			cur := errorDelay
			if cur < listErrorBackoffBase {
				cur = listErrorBackoffBase
			}
			return stealth.JitterSpec{Base: cur, Min: cur, Max: cur}
		}
		cur := delay
		if p.idleState() >= idle.Idle {
			cur = p.pollDelayFor(cur)
		}
		if cur <= 0 {

			return stealth.JitterSpec{Base: 0, Min: 0, Max: 0}
		}

		if cur > time.Duration(maxPollIntervalMs)*time.Millisecond {
			cur = time.Duration(maxPollIntervalMs) * time.Millisecond
		}
		floor := base
		if burst > 0 {
			floor = pollBurstFloor
		}
		return stealth.JitterSpec{Base: cur, Spread: 0.2, Min: floor, Max: time.Duration(maxPollIntervalMs) * time.Millisecond}
	}, p.pollWake, func(ctx context.Context) bool {
		select {
		case <-p.deadCh:
			return false
		default:
		}
		if !poll() {
			return false
		}
		return true
	})
}

func (p *Pipe) pendingDeleteEmpty() bool {
	p.deferMu.Lock()
	empty := len(p.pendingDelete) == 0 && len(p.staleHistory) == 0
	p.deferMu.Unlock()
	return empty
}

func (p *Pipe) idleHead(lastProgress time.Time) bool {
	p.headMu.Lock()
	hasHead := p.lastKey != ""
	p.headMu.Unlock()
	window := p.rescanEvery()
	if !hasHead || time.Since(lastProgress) < window {
		return false
	}

	if last := p.lastWrite.Load(); last != 0 {
		if time.Since(time.Unix(0, last)) < window {
			return false
		}
	}
	return true
}

func (p *Pipe) pollOnce(ctx context.Context) (int, error) {
	p.headMu.Lock()
	initialized := p.initialized
	startAfter := p.lastKey
	p.headMu.Unlock()

	if !initialized {
		ok, err := p.initializeReadCursor(ctx)
		if err != nil {
			return 0, err
		}
		if !ok {
			return 0, transport.ErrPipeReset
		}
		p.headMu.Lock()
		if !p.initialized {
			p.headMu.Unlock()
			return 0, transport.ErrPipeReset
		}
		startAfter = p.lastKey
		p.headMu.Unlock()
	}

	opts := minio.ListObjectsOptions{
		Prefix:    p.readPrefix,
		Recursive: true,
	}
	if startAfter != "" {
		opts.StartAfter = startAfter
	}

	var objects []listedObject
	var listErr error
	listCtx, cancelList := p.s3Context(s3RequestTimeout)
	objectCh := p.store.ListObjects(listCtx, p.cfg.Bucket, opts)

	for object := range objectCh {
		if object.Err != nil {
			if listErr == nil {
				listErr = object.Err
			}
			continue
		}
		objects = append(objects, listedObject{
			key:      object.Key,
			size:     object.Size,
			modified: object.LastModified,
		})
	}
	if listErr == nil && listCtx.Err() != nil {
		listErr = listCtx.Err()
	}
	cancelList()
	if listErr != nil {
		return 0, listErr
	}

	if len(objects) == 0 {
		return 0, nil
	}

	sort.Slice(objects, func(i, j int) bool { return objects[i].key < objects[j].key })

	keep := make(map[string]struct{}, len(objects))
	for _, obj := range objects {
		keep[obj.key] = struct{}{}
	}
	p.pruneDeferred(keep)

	delivered := 0
	for _, obj := range objects {
		if startAfter != "" && obj.key <= startAfter {

			continue
		}
		if p.isPendingDelete(obj.key) {

			continue
		}

		if !p.processFile(ctx, obj) {
			break
		}

		p.advanceReadHead(obj.key)
		delivered++
	}
	return delivered, nil
}

var existingHistorySkipThreshold = 16

func (p *Pipe) initializeReadCursor(ctx context.Context) (bool, error) {
	last, history, ok, err := p.initReadHead(ctx)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, transport.ErrPipeReset
	}
	p.headMu.Lock()
	if p.initialized {
		p.headMu.Unlock()
		return true, nil
	}
	p.initialized = true
	p.headMu.Unlock()

	skipHistory := len(history) > existingHistorySkipThreshold || p.role != "server"
	if !skipHistory {

		for _, obj := range history {
			if ctx.Err() != nil {
				break
			}
			if !p.processFile(ctx, obj) {
				break
			}
			p.advanceReadHead(obj.key)
		}
		return true, nil
	}

	p.headMu.Lock()
	p.lastKey = last
	p.historyHead = last
	p.headMu.Unlock()

	p.deferMu.Lock()
	for _, obj := range history {
		p.staleHistory = append(p.staleHistory, obj.key)
	}
	p.deferMu.Unlock()
	p.scheduleDeleteFromHistory()
	if p.logger != nil && len(history) > 0 {
		p.logger.Info("silo: skipped ", len(history), " existing objects up to ", last)
	}
	return true, nil
}

func (p *Pipe) scheduleDeleteFromHistory() {
	p.deferMu.Lock()
	for len(p.staleHistory) > 0 && len(p.pendingDelete) < maxPendingDeletes {
		key := p.staleHistory[0]
		p.staleHistory = p.staleHistory[1:]
		p.pendingDelete[key] = struct{}{}
	}
	p.deferMu.Unlock()
}

func (p *Pipe) initReadHead(ctx context.Context) (string, []listedObject, bool, error) {
	listCtx, cancel := context.WithTimeout(ctx, s3RequestTimeout)
	defer cancel()

	objectCh := p.store.ListObjects(listCtx, p.cfg.Bucket, minio.ListObjectsOptions{
		Prefix:    p.readPrefix,
		Recursive: true,
	})
	objects := make([]listedObject, 0, 16)
	var listErr error
	for object := range objectCh {
		if object.Err != nil {
			if listErr == nil {
				listErr = object.Err
			}
			continue
		}
		objects = append(objects, listedObject{
			key:      object.Key,
			size:     object.Size,
			modified: object.LastModified,
		})
	}
	if listErr == nil && listCtx.Err() != nil {
		listErr = listCtx.Err()
	}
	if listErr != nil {
		return "", nil, false, listErr
	}
	if len(objects) == 0 {
		return "", nil, true, nil
	}
	sort.Slice(objects, func(i, j int) bool { return objects[i].key < objects[j].key })
	return objects[len(objects)-1].key, objects, true, nil
}

func (p *Pipe) advanceReadHead(key string) {
	p.headMu.Lock()
	if key > p.lastKey {
		p.lastKey = key
	}
	p.headMu.Unlock()
}

func isMissingObject(err error) bool {
	if err == nil {
		return false
	}
	resp := minio.ToErrorResponse(err)
	return resp.Code == "NoSuchKey" || resp.StatusCode == http.StatusNotFound
}

func (p *Pipe) noteDeferred(key string, modified time.Time) bool {
	p.deferMu.Lock()
	defer p.deferMu.Unlock()
	if p.deferred == nil {
		p.deferred = make(map[string]*deferredBatch)
	}
	state := p.deferred[key]
	if state == nil {
		state = &deferredBatch{firstSeen: time.Now()}
		p.deferred[key] = state
	}
	state.attempts++
	if state.attempts > incompleteBatchMaxTries {
		return true
	}
	since := state.firstSeen
	if !modified.IsZero() {
		since = modified
	}
	return time.Since(since) > incompleteBatchGrace
}

func (p *Pipe) clearDeferred(key string) {
	p.deferMu.Lock()
	delete(p.deferred, key)
	p.deferMu.Unlock()
}

func (p *Pipe) pruneDeferred(keep map[string]struct{}) {
	p.deferMu.Lock()
	for key := range p.deferred {
		if _, ok := keep[key]; !ok {
			delete(p.deferred, key)
		}
	}
	p.deferMu.Unlock()
}

func (p *Pipe) deferOrDrop(obj listedObject, reason string) bool {
	if p.noteDeferred(obj.key, obj.modified) {
		if p.logger != nil {
			p.logger.Warn("silo: dropping undeliverable object ", obj.key, " (", reason, ")")
		}
		return true
	}
	if p.logger != nil {
		p.logger.Debug("silo: deferring object ", obj.key, " (", reason, ")")
	}
	return false
}

const maxPendingDeletes = 4096

func (p *Pipe) removeObject(ctx context.Context, key string) bool {
	for attempt := 0; attempt < 2; attempt++ {
		err := p.store.RemoveObject(ctx, p.cfg.Bucket, key, minio.RemoveObjectOptions{})
		if err == nil || isMissingObject(err) {
			return true
		}
		if attempt == 0 {
			select {
			case <-ctx.Done():
			case <-time.After(20 * time.Millisecond):
			}
			continue
		}
		if p.logger != nil {
			p.logger.Warn("silo: remove object ", key, ": ", err)
		}
	}
	return false
}

func (p *Pipe) scheduleDelete(key string) {
	p.deferMu.Lock()
	if p.pendingDelete == nil {
		p.pendingDelete = make(map[string]struct{})
	}
	if len(p.pendingDelete) < maxPendingDeletes {
		p.pendingDelete[key] = struct{}{}
	}
	p.deferMu.Unlock()
}

func (p *Pipe) isPendingDelete(key string) bool {
	p.deferMu.Lock()
	_, ok := p.pendingDelete[key]
	p.deferMu.Unlock()
	return ok
}

func (p *Pipe) retryPendingDeletes(ctx context.Context) {
	p.scheduleDeleteFromHistory()
	p.flushDeletes(ctx)
}

func (p *Pipe) processFile(ctx context.Context, obj listedObject) bool {
	key := obj.key

	limit := p.maxObjectReadBytes()
	if obj.size > limit {
		if p.deferOrDrop(obj, "object too large") {
			return p.removeObject(ctx, key)
		}
		return false
	}

	readCtx, cancelRead := p.s3Context(s3RequestTimeout)
	objReader, err := p.store.GetObject(readCtx, p.cfg.Bucket, key, minio.GetObjectOptions{})
	if err != nil {
		cancelRead()
		return isMissingObject(err)
	}
	data, err := io.ReadAll(io.LimitReader(objReader, limit+1))
	_ = objReader.Close()
	cancelRead()
	if err != nil {
		return isMissingObject(err)
	}
	if int64(len(data)) > limit {
		if p.deferOrDrop(obj, "object too large") {
			return p.removeObject(ctx, key)
		}
		return false
	}

	if obj.size > 0 && int64(len(data)) != obj.size {
		if p.deferOrDrop(obj, "size mismatch") {
			return p.removeObject(ctx, key)
		}
		return false
	}

	messages, err := parseBatch(data, maxBatchMessageSize)
	if err != nil {
		if p.deferOrDrop(obj, err.Error()) {
			return p.removeObject(ctx, key)
		}
		return false
	}

	p.ctr.NetworkRecv.Add(int64(len(data)))
	if len(messages) > 0 {
		p.sawTraffic.Store(true)
		p.lastDeliveredAt.Store(time.Now().UnixNano())
	}
	for _, msg := range messages {
		p.ctr.UsefulRecv.Add(int64(len(msg)))
		p.ctr.MessagesRecv.Add(1)

		select {
		case p.recvCh <- msg:
		case <-ctx.Done():
			return false
		}
	}
	p.clearDeferred(key)

	if !p.removeObject(ctx, key) {
		p.scheduleDelete(key)
	}
	return true
}

var _ transport.Pipe = (*Pipe)(nil)
var _ transport.Telemetry = (*Pipe)(nil)
