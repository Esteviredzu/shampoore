package security

import (
	"bytes"
	"context"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/transport"
	"golang.org/x/crypto/chacha20poly1305"
)

const (
	RoleClient = "client"
	RoleServer = "server"

	secureVersion  = byte(2)
	secureTypeData = byte(1)

	handshakeVersion = byte(1)
	handshakeInfo    = "shampoore-auth"
	handshakeNonce   = 16
	handshakeMACSize = 32
	maxUserIDBytes   = 128

	handshakeRetryInterval = 500 * time.Millisecond

	defaultHandshakeRefreshInterval = 30 * time.Second

	maxRetiredSalts = 256
)

var handshakeRefreshInterval = defaultHandshakeRefreshInterval

var (
	secureMagic    = [4]byte{'S', 'P', 'V', '2'}
	handshakeMagic = [4]byte{'S', 'P', 'V', '3'}

	ErrAuthentication = errors.New("secure-pipe: authentication failed")

	ErrHandshakeRequired error = handshakePending{}
)

type handshakePending struct{}

func (handshakePending) Error() string { return "secure-pipe: user handshake is required" }

func (handshakePending) Is(target error) bool { return target == transport.ErrHandshakePending }

type PipeIdentity struct {
	UserID          string
	ResolvePassword func(userID string) (string, error)

	DefaultPassword string

	RequireHandshake bool
}

type cipherState struct {
	salt []byte
	key  []byte
	aead cipher.AEAD
}

type SecurePipe struct {
	inner    transport.Pipe
	logger   logging.ContextLogger
	password []byte
	role     string
	identity PipeIdentity

	sendState atomic.Pointer[cipherState]

	sendMu  sync.Mutex
	sendSeq uint64

	recvMu    sync.Mutex
	recvState *cipherState
	replay    replayWindow

	retiredSalts map[string]struct{}
	retiredOrder []string

	keyReady chan struct{}
	ready    atomic.Bool

	handshakeAck atomic.Bool
	handshakeMu  sync.Mutex
	handshakeAt  atomic.Int64

	handshakeAnnouncedAt atomic.Int64

	handshakeCancel context.CancelFunc
	handshakeWG     sync.WaitGroup

	ctxMu sync.Mutex
	ctx   context.Context

	maxPlaintext int
	ctr          transport.Counters
}

func NewSecurePipeWithIdentity(inner transport.Pipe, password, role string, log logging.ContextLogger, identity PipeIdentity) (*SecurePipe, error) {
	if inner == nil {
		return nil, errors.New("secure-pipe: inner pipe is nil")
	}

	role = strings.ToLower(strings.TrimSpace(role))
	if role != RoleClient && role != RoleServer {
		role = ""
	}

	identity.UserID = strings.TrimSpace(identity.UserID)
	if len(identity.UserID) > maxUserIDBytes {
		return nil, errors.New("secure-pipe: user id is too long")
	}
	identity.DefaultPassword = strings.TrimSpace(identity.DefaultPassword)

	maxPlain := inner.MaxMessageSize() - SecureHeaderSize - TagSize
	if maxPlain < 1 {
		return nil, errors.New("secure-pipe: inner pipe too small")
	}

	if role == "" && log != nil {
		log.Warn("secure-pipe: role is not set; using legacy direction auto-detection")
	}

	p := &SecurePipe{
		inner:        inner,
		logger:       log,
		password:     []byte(password),
		role:         role,
		identity:     identity,
		retiredSalts: make(map[string]struct{}),
		maxPlaintext: maxPlain,
	}
	if role == RoleServer && (identity.ResolvePassword != nil || identity.RequireHandshake) {

		p.keyReady = make(chan struct{})
		return p, nil
	}
	p.sendMu.Lock()
	err := p.initSendLocked(password)
	p.sendMu.Unlock()
	if err != nil {
		return nil, err
	}
	return p, nil
}

func (p *SecurePipe) initSendLocked(password string) error {
	if strings.TrimSpace(password) == "" {
		return errors.New("secure-pipe: password must be non-empty")
	}
	salt, err := NewSessionSalt()
	if err != nil {
		return err
	}
	sendInfo := InfoC2S
	if p.role == RoleServer {
		sendInfo = InfoS2C
	}
	key, err := DeriveKeyWithSalt(password, salt, sendInfo)
	if err != nil {
		return err
	}
	aead, err := chacha20poly1305.NewX(key)
	if err != nil {
		return err
	}
	p.password = []byte(password)
	p.sendState.Store(&cipherState{salt: salt, key: key, aead: aead})
	if p.keyReady != nil && !p.ready.Load() {
		p.ready.Store(true)
		close(p.keyReady)
	}
	return nil
}

func (p *SecurePipe) activate(password string) error {
	password = strings.TrimSpace(password)
	if password == "" {
		return ErrAuthentication
	}
	p.sendMu.Lock()
	defer p.sendMu.Unlock()
	if p.ready.Load() {
		if bytes.Equal(p.password, []byte(password)) {
			return nil
		}
		if p.role != RoleServer {
			return ErrAuthentication
		}

		p.recvMu.Lock()
		p.recvState = nil
		p.replay = replayWindow{}
		p.retiredSalts = make(map[string]struct{})
		p.retiredOrder = nil
		p.recvMu.Unlock()
		return p.initSendLocked(password)
	}
	return p.initSendLocked(password)
}

func (p *SecurePipe) waitReady(ctx context.Context) error {
	if p.keyReady == nil || p.ready.Load() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-p.keyReady:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *SecurePipe) Start(ctx context.Context) error {
	if err := p.inner.Start(ctx); err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.ctxMu.Lock()
	p.ctx = ctx
	p.ctxMu.Unlock()
	if p.role == RoleClient && strings.TrimSpace(p.identity.UserID) != "" && len(p.password) > 0 {
		loopCtx, cancel := context.WithCancel(ctx)
		p.handshakeMu.Lock()
		previous := p.handshakeCancel
		p.handshakeCancel = cancel
		p.handshakeMu.Unlock()
		if previous != nil {
			previous()
		}
		p.handshakeWG.Add(1)
		go p.handshakeLoop(loopCtx)
	}
	return nil
}

func (p *SecurePipe) handshakeLoop(ctx context.Context) {
	defer p.handshakeWG.Done()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		if ctx.Err() != nil {
			return
		}
		if p.handshakeDue() {
			if err := p.sendHandshake(ctx); err != nil && p.logger != nil {
				p.logger.Debug("secure-pipe: handshake prelude retry: ", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *SecurePipe) Stop(ctx context.Context) error {
	p.handshakeMu.Lock()
	cancel := p.handshakeCancel
	p.handshakeCancel = nil
	p.handshakeMu.Unlock()
	if cancel != nil {
		cancel()
	}
	err := p.inner.Stop(ctx)
	done := make(chan struct{})
	go func() {
		p.handshakeWG.Wait()
		close(done)
	}()
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-done:
	case <-ctx.Done():
	}
	return err
}

func (p *SecurePipe) ResetSession() {
	if p == nil || p.role != RoleClient {
		return
	}
	if strings.TrimSpace(p.identity.UserID) == "" {
		return
	}

	p.handshakeMu.Lock()
	p.handshakeAck.Store(false)
	p.handshakeAt.Store(0)
	restart := p.handshakeCancel
	p.handshakeCancel = nil
	p.handshakeMu.Unlock()
	if restart != nil {
		restart()
	}

	p.sendMu.Lock()
	password := string(p.password)
	p.sendMu.Unlock()
	if strings.TrimSpace(password) == "" {
		return
	}

	p.recvMu.Lock()
	if p.recvState != nil && len(p.recvState.salt) > 0 {
		p.retireSaltLocked(p.recvState.salt)
	}
	p.recvState = nil
	p.replay = replayWindow{}
	p.recvMu.Unlock()

	if err := p.initSendLocked(password); err != nil {
		p.warn("secure-pipe: reset session: ", err)
		return
	}
	p.ready.Store(true)

	p.ctxMu.Lock()
	baseCtx := p.ctx
	p.ctxMu.Unlock()
	if baseCtx != nil {
		loopCtx, cancel := context.WithCancel(baseCtx)
		p.handshakeMu.Lock()
		previous := p.handshakeCancel
		p.handshakeCancel = cancel
		p.handshakeMu.Unlock()
		if previous != nil {
			previous()
		}
		p.handshakeWG.Add(1)
		go p.handshakeLoop(loopCtx)
	}
}

func (p *SecurePipe) ResetSessionIfHandshaken() bool {
	if p == nil || p.role != RoleClient || strings.TrimSpace(p.identity.UserID) == "" {
		return false
	}
	p.ResetSession()
	return true
}

func (p *SecurePipe) handshakeDue() bool {
	if p.role != RoleClient || strings.TrimSpace(p.identity.UserID) == "" {
		return false
	}
	last := p.handshakeAt.Load()
	if last == 0 {
		return true
	}

	interval := handshakeRetryInterval
	if p.handshakeAck.Load() {
		interval = handshakeRefreshInterval
	}
	return time.Since(time.Unix(0, last)) >= interval
}

func (p *SecurePipe) NotifyNetworkChanged() {
	if n, ok := p.inner.(interface{ NotifyNetworkChanged() }); ok {
		n.NotifyNetworkChanged()
	}
}

func (p *SecurePipe) ResetPools() {
	if p == nil {
		return
	}
	if r, ok := p.inner.(transport.PoolResetter); ok {
		r.ResetPools()
	}
}

func (p *SecurePipe) Ready() <-chan struct{} { return readyOf(p.inner) }

func (p *SecurePipe) LastError() string {
	if p == nil || p.inner == nil {
		return ""
	}
	if e, ok := p.inner.(interface{ LastError() string }); ok {
		return e.LastError()
	}
	if e, ok := p.inner.(interface{ LastError() error }); ok {
		if err := e.LastError(); err != nil {
			return err.Error()
		}
	}
	return ""
}

func (p *SecurePipe) SetIdleController(c *idle.Controller) {
	if n, ok := p.inner.(interface{ SetIdleController(*idle.Controller) }); ok {
		n.SetIdleController(c)
	}
}
func (p *SecurePipe) SessionID() string   { return p.inner.SessionID() }
func (p *SecurePipe) MaxMessageSize() int { return p.maxPlaintext }

func (p *SecurePipe) Authenticated() bool { return true }

func (p *SecurePipe) SendMessage(ctx context.Context, data []byte, key string) error {
	if len(data) > p.maxPlaintext {
		return errors.New("secure-pipe: plaintext too large")
	}
	if p.role == RoleClient && strings.TrimSpace(p.identity.UserID) != "" && p.handshakeDue() {
		if err := p.sendHandshake(ctx); err != nil && p.logger != nil {
			p.logger.Debug("secure-pipe: retry handshake prelude: ", err)
		}
	}
	if err := p.waitReady(ctx); err != nil {
		return err
	}

	state := p.sendState.Load()
	if state == nil || len(state.key) == 0 || len(state.salt) == 0 {
		return ErrHandshakeRequired
	}

	p.sendMu.Lock()

	state = p.sendState.Load()
	if state == nil || len(state.key) == 0 || len(state.salt) == 0 {
		p.sendMu.Unlock()
		return ErrHandshakeRequired
	}
	seq := p.sendSeq
	if seq == math.MaxUint64 {
		p.sendMu.Unlock()
		return errors.New("secure-pipe: sequence exhausted; re-establish session")
	}
	p.sendSeq++
	p.sendMu.Unlock()

	nonce := nonceBytes(seq)

	blob := make([]byte, SecureHeaderSize, SecureHeaderSize+len(data)+state.aead.Overhead())
	copy(blob[0:4], secureMagic[:])
	blob[4] = secureVersion
	blob[5] = secureTypeData
	copy(blob[6:6+SaltSize], state.salt)
	binary.BigEndian.PutUint64(blob[6+SaltSize:SecureHeaderSize], seq)
	blob = state.aead.Seal(blob, nonce[:], data, blob[:SecureHeaderSize])

	if err := p.inner.SendMessage(ctx, blob, key); err != nil {
		return err
	}
	p.ctr.UsefulSent.Add(int64(len(data)))
	p.ctr.NetworkSent.Add(int64(len(blob)))
	p.ctr.MessagesSent.Add(1)
	p.ctr.FramesSent.Add(1)
	return nil
}

func (p *SecurePipe) ReceiveMessage(ctx context.Context) ([]byte, error) {
	for {
		blob, err := p.inner.ReceiveMessage(ctx)
		if err != nil {
			return nil, err
		}
		if isHandshakeBlob(blob) {
			if err := p.acceptHandshake(blob); err != nil {
				return nil, err
			}
			continue
		}
		if p.keyReady != nil && !p.ready.Load() {

			if p.identity.RequireHandshake || p.identity.DefaultPassword == "" {

				return nil, ErrHandshakeRequired
			}
			if err := p.activate(p.identity.DefaultPassword); err != nil {
				return nil, err
			}
		}
		plain, ok := p.open(blob)
		if !ok {
			continue
		}
		p.handshakeAck.Store(true)
		p.ctr.UsefulRecv.Add(int64(len(plain)))
		p.ctr.NetworkRecv.Add(int64(len(blob)))
		p.ctr.MessagesRecv.Add(1)
		p.ctr.FramesRecv.Add(1)
		return plain, nil
	}
}

func isHandshakeBlob(blob []byte) bool {
	return len(blob) >= len(handshakeMagic) &&
		blob[0] == handshakeMagic[0] && blob[1] == handshakeMagic[1] &&
		blob[2] == handshakeMagic[2] && blob[3] == handshakeMagic[3]
}

func (p *SecurePipe) sendHandshake(ctx context.Context) error {
	if p.role != RoleClient || strings.TrimSpace(p.identity.UserID) == "" {
		return nil
	}
	p.handshakeMu.Lock()
	defer p.handshakeMu.Unlock()

	if !p.handshakeDue() {
		return nil
	}
	password := ""
	p.sendMu.Lock()
	if len(p.password) > 0 {
		password = string(p.password)
	}
	p.sendMu.Unlock()
	if password == "" {
		return errors.New("secure-pipe: handshake password is empty")
	}
	frame, err := buildHandshake(p.identity.UserID, password)
	if err != nil {
		return err
	}
	if len(frame) > p.inner.MaxMessageSize() {
		return errors.New("secure-pipe: handshake prelude is too large")
	}
	if err := p.inner.SendMessage(ctx, frame, ""); err != nil {
		return err
	}
	p.handshakeAt.Store(time.Now().UnixNano())
	return nil
}

func (p *SecurePipe) acceptHandshake(blob []byte) error {
	if p.role != RoleServer {
		return ErrAuthentication
	}
	userID, err := parseHandshakeUser(blob)
	if err != nil {
		return err
	}
	expected := strings.TrimSpace(p.identity.UserID)
	if expected != "" && userID != expected {
		return fmt.Errorf("%w: unexpected user %q", ErrAuthentication, userID)
	}

	password := p.identity.DefaultPassword
	if strings.TrimSpace(password) == "" {
		p.sendMu.Lock()
		password = string(p.password)
		p.sendMu.Unlock()
	}
	if p.identity.ResolvePassword != nil {
		resolved, err := p.identity.ResolvePassword(userID)
		if err != nil {
			return err
		}
		if strings.TrimSpace(resolved) != "" {
			password = resolved
		}
	}
	if strings.TrimSpace(password) == "" {
		return fmt.Errorf("%w: no key for user %q", ErrAuthentication, userID)
	}
	if !verifyHandshake(blob, password) {
		return fmt.Errorf("%w: key mismatch for user %q", ErrAuthentication, userID)
	}
	return p.activate(password)
}

func buildHandshake(userID, password string) ([]byte, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return nil, errors.New("secure-pipe: handshake user id is empty")
	}
	if len(userID) > maxUserIDBytes {
		return nil, errors.New("secure-pipe: handshake user id is too long")
	}
	nonce := make([]byte, handshakeNonce)
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	body := make([]byte, 0, 4+1+2+len(userID)+handshakeNonce)
	body = append(body, handshakeMagic[:]...)
	body = append(body, handshakeVersion)
	body = binary.BigEndian.AppendUint16(body, uint16(len(userID)))
	body = append(body, userID...)
	body = append(body, nonce...)

	key, err := DeriveKeyWithSalt(password, nonce, handshakeInfo)
	if err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, key)
	mac.Write(body)
	return append(body, mac.Sum(nil)...), nil
}

func parseHandshakeUser(blob []byte) (string, error) {
	headerLen := 4 + 1 + 2
	if len(blob) < headerLen+handshakeNonce+handshakeMACSize {
		return "", fmt.Errorf("%w: short handshake", ErrAuthentication)
	}
	if !isHandshakeBlob(blob) {
		return "", fmt.Errorf("%w: bad handshake magic", ErrAuthentication)
	}
	if blob[4] != handshakeVersion {
		return "", fmt.Errorf("%w: unsupported handshake version", ErrAuthentication)
	}
	idLen := int(binary.BigEndian.Uint16(blob[5:7]))
	if idLen <= 0 || idLen > maxUserIDBytes || len(blob) != headerLen+idLen+handshakeNonce+handshakeMACSize {
		return "", fmt.Errorf("%w: invalid handshake length", ErrAuthentication)
	}
	userID := string(blob[headerLen : headerLen+idLen])
	if strings.TrimSpace(userID) == "" {
		return "", fmt.Errorf("%w: empty handshake user", ErrAuthentication)
	}
	return userID, nil
}

func verifyHandshake(blob []byte, password string) bool {
	headerLen := 4 + 1 + 2
	idLen := int(binary.BigEndian.Uint16(blob[5:7]))
	if len(blob) != headerLen+idLen+handshakeNonce+handshakeMACSize {
		return false
	}
	body := blob[:headerLen+idLen+handshakeNonce]
	nonce := blob[headerLen+idLen : headerLen+idLen+handshakeNonce]
	wantMAC := blob[len(body):]
	key, err := DeriveKeyWithSalt(password, nonce, handshakeInfo)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, key)
	mac.Write(body)
	return hmac.Equal(mac.Sum(nil), wantMAC)
}

func (p *SecurePipe) open(blob []byte) ([]byte, bool) {
	if len(blob) < SecureHeaderSize+TagSize {
		p.warn("secure-pipe: dropping short message")
		return nil, false
	}
	if blob[0] != secureMagic[0] || blob[1] != secureMagic[1] ||
		blob[2] != secureMagic[2] || blob[3] != secureMagic[3] {
		p.warn("secure-pipe: dropping message with bad magic")
		return nil, false
	}
	if blob[4] != secureVersion || blob[5] != secureTypeData {
		p.warn("secure-pipe: dropping message with unsupported version/type")
		return nil, false
	}

	salt := blob[6 : 6+SaltSize]
	seq := binary.BigEndian.Uint64(blob[6+SaltSize : SecureHeaderSize])
	header := blob[:SecureHeaderSize]
	ciphertext := blob[SecureHeaderSize:]

	if state := p.sendState.Load(); state != nil && len(state.salt) > 0 && bytes.Equal(salt, state.salt) {
		p.warn("secure-pipe: dropping reflected message")
		return nil, false
	}

	p.recvMu.Lock()
	defer p.recvMu.Unlock()

	nonce := nonceBytes(seq)
	var plain []byte
	if p.recvState != nil && bytes.Equal(p.recvState.salt, salt) {
		var err error
		plain, err = p.recvState.aead.Open(nil, nonce[:], ciphertext, header)
		if err != nil {
			p.warn("secure-pipe: dropping undecryptable message: ", err)
			return nil, false
		}
	} else {
		if _, retired := p.retiredSalts[string(salt)]; retired {
			p.warn("secure-pipe: dropping message with a retired session salt")
			return nil, false
		}
		p.sendMu.Lock()
		password := string(p.password)
		p.sendMu.Unlock()

		state, plain2, err := p.recvStateFor(password, salt, header, seq, ciphertext)
		if err != nil {
			p.warn("secure-pipe: dropping undecryptable message: ", err)
			return nil, false
		}
		plain = plain2
		if p.recvState != nil {
			p.retireSaltLocked(p.recvState.salt)
		}
		p.recvState = state

		p.replay = replayWindow{}
	}

	if !p.replay.checkAndMark(seq) {
		p.warn("secure-pipe: dropping replayed message seq=", seq)
		return nil, false
	}
	return plain, true
}

func (p *SecurePipe) recvStateFor(password string, salt, header []byte, seq uint64, ciphertext []byte) (*cipherState, []byte, error) {
	var lastErr error
	nonce := nonceBytes(seq)
	for _, info := range p.receiveInfos() {
		key, err := DeriveKeyWithSalt(password, salt, info)
		if err != nil {
			return nil, nil, err
		}
		aead, err := chacha20poly1305.NewX(key)
		if err != nil {
			return nil, nil, err
		}
		if len(ciphertext) < aead.Overhead() {
			return nil, nil, errors.New("ciphertext too short")
		}
		plain, err := aead.Open(nil, nonce[:], ciphertext, header)
		if err == nil {
			return &cipherState{
				salt: append([]byte(nil), salt...),
				key:  key,
				aead: aead,
			}, plain, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = errors.New("no receive key candidates")
	}
	return nil, nil, lastErr
}

func (p *SecurePipe) retireSaltLocked(salt []byte) {
	if p.retiredSalts == nil {
		p.retiredSalts = make(map[string]struct{})
	}
	key := string(salt)
	if _, ok := p.retiredSalts[key]; ok {
		return
	}
	p.retiredSalts[key] = struct{}{}
	p.retiredOrder = append(p.retiredOrder, key)
	for len(p.retiredOrder) > maxRetiredSalts {
		oldest := p.retiredOrder[0]
		p.retiredOrder = p.retiredOrder[1:]
		delete(p.retiredSalts, oldest)
	}
}

func (p *SecurePipe) receiveInfos() []string {
	switch p.role {
	case RoleClient:
		return []string{InfoS2C}
	case RoleServer:
		return []string{InfoC2S}
	default:

		return []string{InfoS2C, InfoC2S}
	}
}

func nonceBytes(seq uint64) [NonceSize]byte {
	var nonce [NonceSize]byte
	binary.BigEndian.PutUint64(nonce[NonceSize-8:], seq)
	return nonce
}

func (p *SecurePipe) warn(args ...any) {
	if p.logger != nil {
		p.logger.Warn(args...)
	}
}

func (p *SecurePipe) DeleteMessage(ctx context.Context, key string) error {
	return p.inner.DeleteMessage(ctx, key)
}

func (p *SecurePipe) WalkLayers() []transport.Layer {
	out := []transport.Layer{{
		Kind: "security", Type: "xchacha",
		Snapshot: p.ctr.Snapshot(),
	}}
	if tw, ok := p.inner.(transport.Telemetry); ok {
		out = append(out, tw.WalkLayers()...)
	}
	return out
}

var _ transport.Telemetry = (*SecurePipe)(nil)
