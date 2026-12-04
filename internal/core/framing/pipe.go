package framing

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Esteviredzu/shampoore/internal/core/channel"
	"github.com/Esteviredzu/shampoore/internal/idle"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

const (
	sendQueueCap   = 1024
	enqueueTimeout = 500 * time.Millisecond

	idleFrameEvery     = 200 * time.Millisecond
	deepIdleFrameEvery = time.Second
)

type Config struct {
	Width, Height int
	Cols, Rows    int
	CellSize      int
	FPS           int
	Bitrate       string
	Copies        int
}

func DefaultConfig() Config {
	return Config{
		Cols:     60,
		Rows:     40,
		CellSize: 16,
		FPS:      30,
		Bitrate:  "600K",
		Copies:   1,
	}
}

type Pipe struct {
	ch      channel.MediaChannel
	cfg     Config
	palette *Palette
	enc     VideoEncoder
	dec     VideoDecoder

	cells        int
	payloadBytes int
	maxMessage   int
	maxData      int
	hdrCells     int

	frameDur time.Duration

	sendCh chan []byte
	kickCh chan struct{}
	carry  []byte
	recvCh chan []byte

	ctx    context.Context
	cancel context.CancelFunc

	startMu  sync.Mutex
	started  atomic.Bool
	stopOnce sync.Once
	wg       sync.WaitGroup

	yuvBuf     []byte
	idleYUV    []byte
	payloadBuf []byte
	dataBuf    []byte
	decodeBuf  []byte

	stFrames  atomic.Int64
	stBytes   atomic.Int64
	stMsgs    atomic.Int64
	stFull    atomic.Int64
	stSendErr atomic.Int64

	ctr transport.Counters
}

func NewPipe(ch channel.MediaChannel, cfg Config, palette *Palette) (*Pipe, error) {
	if ch == nil {
		return nil, errors.New("framing: nil media channel")
	}
	if palette == nil {
		return nil, errors.New("framing: nil palette")
	}
	if cfg.CellSize <= 0 {
		cfg.CellSize = 16
	}
	if cfg.Cols <= 0 {
		cfg.Cols = 60
	}
	if cfg.Rows <= 0 {
		cfg.Rows = 40
	}

	grid := Grid{
		CellSize: cfg.CellSize,
		Cols:     cfg.Cols,
		Rows:     cfg.Rows,
	}
	autoW, autoH, payloadBytes, maxData, maxMessage, err := grid.DeriveLayout(palette)
	if err != nil {
		return nil, err
	}
	if cfg.Width <= 0 {
		cfg.Width = autoW
	}
	if cfg.Height <= 0 {
		cfg.Height = autoH
	}
	if cfg.Width < cfg.Cols*cfg.CellSize {
		return nil, fmt.Errorf("framing: frame width %d < active %d",
			cfg.Width, cfg.Cols*cfg.CellSize)
	}
	if cfg.Height < cfg.Rows*cfg.CellSize {
		return nil, fmt.Errorf("framing: frame height %d < active %d",
			cfg.Height, cfg.Rows*cfg.CellSize)
	}
	if cfg.FPS <= 0 {
		cfg.FPS = 30
	}
	if cfg.Bitrate == "" {
		cfg.Bitrate = "600K"
	}
	if cfg.Copies <= 0 {
		cfg.Copies = 1
	}

	const recvBufferSize = 2048
	return &Pipe{
		ch:           ch,
		cfg:          cfg,
		palette:      palette,
		cells:        cfg.Cols * cfg.Rows,
		payloadBytes: payloadBytes,
		maxMessage:   maxMessage,
		maxData:      maxData,
		hdrCells:     palette.HdrCells(),
		frameDur:     time.Second / time.Duration(cfg.FPS),
		sendCh:       make(chan []byte, sendQueueCap),
		kickCh:       make(chan struct{}, 1),
		recvCh:       make(chan []byte, recvQueueSize(recvBufferSize)),
	}, nil
}

func recvQueueSize(n int) int { return n }

func (p *Pipe) Start(ctx context.Context) error {
	p.startMu.Lock()
	defer p.startMu.Unlock()
	if p.started.Load() {
		return nil
	}

	enc, err := NewEncoder(p.cfg.Width, p.cfg.Height, p.cfg.FPS, p.cfg.Bitrate)
	if err != nil {
		return err
	}
	dec, err := NewDecoder(p.cfg.Width, p.cfg.Height, p.cfg.FPS)
	if err != nil {
		_ = enc.Close()
		return err
	}
	p.ctx, p.cancel = context.WithCancel(ctx)
	p.enc = enc
	p.dec = dec

	p.yuvBuf = make([]byte, YUVSize(p.cfg.Width, p.cfg.Height))
	uStart := p.cfg.Width * p.cfg.Height
	for i := uStart; i < len(p.yuvBuf); i++ {
		p.yuvBuf[i] = 128
	}

	p.payloadBuf = make([]byte, p.payloadBytes)
	p.dataBuf = make([]byte, 0, p.maxData)
	p.decodeBuf = make([]byte, p.payloadBytes)

	p.idleYUV = make([]byte, len(p.yuvBuf))
	copy(p.idleYUV, p.yuvBuf)
	EncodeFrameYUV(p.idleYUV, p.cfg.Width, p.cfg.Height,
		p.cfg.Cols, p.cfg.Rows, p.cfg.CellSize, p.payloadBuf, p.palette)
	clear(p.payloadBuf)

	p.started.Store(true)
	p.wg.Add(2)
	go p.recvLoop()
	go p.sendLoop()
	log.Printf("[framing] started: %dx%d cells, %d bit/cell (%d shades), payload=%dB/frame, max_msg=%d",
		p.cfg.Cols, p.cfg.Rows, p.palette.BitsPerCell, p.palette.Shades(),
		p.payloadBytes, p.maxMessage)
	return nil
}

func (p *Pipe) Stop(ctx context.Context) error {
	p.startMu.Lock()
	cancel := p.cancel
	p.startMu.Unlock()
	p.stopOnce.Do(func() {
		if cancel != nil {
			cancel()
		}
	})
	p.wg.Wait()
	if p.enc != nil {
		_ = p.enc.Close()
	}
	if p.dec != nil {
		_ = p.dec.Close()
	}
	return nil
}

func (p *Pipe) SessionID() string                                   { return "framing" }
func (p *Pipe) MaxMessageSize() int                                 { return p.maxMessage }
func (p *Pipe) DeleteMessage(ctx context.Context, key string) error { return nil }

func (p *Pipe) WalkLayers() []transport.Layer {
	return []transport.Layer{{Kind: "pipe", Type: "framing", Snapshot: p.ctr.Snapshot()}}
}

func (p *Pipe) SendMessage(ctx context.Context, data []byte, key string) error {
	if !p.started.Load() {
		return errors.New("framing: pipe not started")
	}
	if len(data) == 0 {
		return nil
	}
	if len(data) > p.maxMessage {
		return fmt.Errorf("framing: message too large (%d > %d)",
			len(data), p.maxMessage)
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	t := time.NewTimer(enqueueTimeout)
	defer t.Stop()
	select {
	case p.sendCh <- cp:
		idle.Observe(int64(len(cp)), 0)
		select {
		case p.kickCh <- struct{}{}:
		default:
		}
		return nil
	case <-t.C:
		n := p.stFull.Add(1)
		if n <= 5 || n%100 == 0 {
			log.Printf("[framing] send queue FULL (%d bytes pending), "+
				"dropping %d bytes — KCP will retransmit (total drops=%d)",
				len(p.sendCh), len(cp), n)
		}
		return errors.New("framing: send queue full")
	case <-ctx.Done():
		return ctx.Err()
	case <-p.ctx.Done():
		return p.ctx.Err()
	}
}

func (p *Pipe) sendLoop() {
	defer p.wg.Done()

	var repeat [][]byte
	repeatLeft := 0
	var lastIdle time.Time
	var pending bool
	timer := time.NewTimer(p.frameDur)
	defer timer.Stop()
	idleChanges := idle.Current().Changes()
	nextDelay := func() time.Duration {
		if pending || repeatLeft > 0 {
			return p.frameDur
		}
		if every := idleFrameDelay(); every > p.frameDur {
			return every
		}
		return p.frameDur
	}
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-idleChanges:
			idleChanges = idle.Current().Changes()
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(nextDelay())
			continue
		case <-p.kickCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(p.frameDur)
			continue
		case <-timer.C:
			timer.Reset(nextDelay())
		}

		var batch [][]byte
		if repeatLeft > 0 {
			batch = repeat
			repeatLeft--
		} else {
			batch = p.takeBatch()
			if len(batch) > 0 && p.cfg.Copies > 1 {
				repeat = batch
				repeatLeft = p.cfg.Copies - 1
			}
		}

		pending = len(batch) > 0
		var err error
		if len(batch) == 0 {
			if p.shouldSendIdle(&lastIdle) {
				err = p.sendIdle()
			}
		} else {
			err = p.sendBatch(batch)
		}
		if err != nil {
			if p.ctx.Err() != nil {
				return
			}
			n := p.stSendErr.Add(1)
			if n <= 5 || n%300 == 0 {
				log.Printf("[framing] send error (total=%d): %v", n, err)
			}
		}
	}
}

func idleFrameDelay() time.Duration {
	switch idle.CurrentState() {
	case idle.Idle:
		return idleFrameEvery
	case idle.DeepIdle:
		return deepIdleFrameEvery
	}
	return 0
}

func (p *Pipe) shouldSendIdle(lastIdle *time.Time) bool {
	every := idleFrameDelay()
	if every <= 0 || every <= p.frameDur {
		return true
	}
	now := time.Now()
	if !lastIdle.IsZero() && now.Sub(*lastIdle) < every {
		return false
	}
	*lastIdle = now
	return true
}

func (p *Pipe) takeBatch() [][]byte {
	var out [][]byte
	used := 0
	if p.carry != nil {
		out = append(out, p.carry)
		used += len(p.carry) + RecHdr
		p.carry = nil
	}
	for used < p.maxData {
		select {
		case m := <-p.sendCh:
			if used+len(m)+RecHdr > p.maxData {
				p.carry = m
				return out
			}
			out = append(out, m)
			used += len(m) + RecHdr
		default:
			return out
		}
	}
	return out
}

func (p *Pipe) sendBatch(batch [][]byte) error {
	data := p.dataBuf[:0]
	for _, m := range batch {
		n := len(m)
		data = append(data, byte(n), byte(n>>8))
		data = append(data, m...)
	}
	payload := p.payloadBuf
	clear(payload)
	binary.LittleEndian.PutUint32(payload[0:4], uint32(len(data)))
	binary.LittleEndian.PutUint32(payload[4:8], crc32.ChecksumIEEE(data))
	copy(payload[HdrLen:], data)
	p.stMsgs.Add(int64(len(batch)))
	p.ctr.UsefulSent.Add(int64(len(data)))
	p.ctr.MessagesSent.Add(int64(len(batch)))
	EncodeFrameYUV(p.yuvBuf, p.cfg.Width, p.cfg.Height, p.cfg.Cols, p.cfg.Rows,
		p.cfg.CellSize, payload, p.palette)
	return p.emitPrepared(p.yuvBuf)
}

func (p *Pipe) sendIdle() error {
	return p.emitPrepared(p.idleYUV)
}

func (p *Pipe) emitPrepared(yuv []byte) error {
	frame, err := p.enc.Encode(yuv)
	if err != nil {
		return fmt.Errorf("framing: encode: %w", err)
	}

	var werr error
	werr = p.ch.WriteRawVP8(frame)
	if werr != nil {
		return fmt.Errorf("framing: write: %w", werr)
	}

	p.ctr.NetworkSent.Add(int64(len(frame)))
	p.ctr.FramesSent.Add(1)

	p.stFrames.Add(1)
	p.stBytes.Add(int64(len(frame)))
	return nil
}

func (p *Pipe) ReceiveMessage(ctx context.Context) ([]byte, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case data, ok := <-p.recvCh:
		if !ok {
			return nil, io.EOF
		}
		idle.Observe(0, int64(len(data)))
		return data, nil
	}
}

func (p *Pipe) recvLoop() {
	defer p.wg.Done()
	defer close(p.recvCh)
	frameCount := 0
	decodeFails := 0
	badLens := 0
	crcFails := 0
	truncated := 0
	for {
		select {
		case <-p.ctx.Done():
			return
		default:
		}
		raw, err := p.ch.Receive(p.ctx)
		if err != nil {
			if p.ctx.Err() == nil {
				log.Printf("[framing] recv loop exit: %v", err)
			}
			return
		}
		frameCount++
		p.ctr.NetworkRecv.Add(int64(len(raw)))
		p.ctr.FramesRecv.Add(1)

		yuv, err := p.dec.Decode(raw)
		if err != nil {
			decodeFails++
			if decodeFails <= 5 || decodeFails%300 == 0 {
				log.Printf("[framing] decode fail #%d vp8=%d (total=%d): %v",
					frameCount, len(raw), decodeFails, err)
			}
			continue
		}
		if yuv == nil {
			continue
		}
		payload := DecodeFrameYUVInto(p.decodeBuf, yuv, p.cfg.Width,
			p.cfg.Cols, p.cfg.Rows, p.cfg.CellSize, p.payloadBytes, p.palette)
		if payload == nil {
			continue
		}
		length := binary.LittleEndian.Uint32(payload[0:4])
		if length == 0 {
			if frameCount%1800 == 0 {
				log.Printf("[framing] recv idle summary frames=%d", frameCount)
			}
			continue
		}
		if int(length) > p.maxData {
			badLens++
			if badLens <= 5 || badLens%300 == 0 {
				log.Printf("[framing] bad length len=%d max=%d (total=%d)",
					length, p.maxData, badLens)
			}
			continue
		}
		crcGot := binary.LittleEndian.Uint32(payload[4:8])
		data := payload[HdrLen : HdrLen+int(length)]
		if crc32.ChecksumIEEE(data) != crcGot {
			crcFails++
			if crcFails <= 5 || crcFails%300 == 0 {
				log.Printf("[framing] crc fail len=%d (total=%d)", length, crcFails)
			}
			continue
		}
		off := 0
		n := 0
		for off+RecHdr <= len(data) {
			mlen := int(data[off]) | int(data[off+1])<<8
			off += RecHdr
			if mlen == 0 {
				break
			}
			if off+mlen > len(data) {
				truncated++
				if truncated <= 5 || truncated%300 == 0 {
					log.Printf("[framing] truncated record (%d+%d > %d, total=%d)",
						off, mlen, len(data), truncated)
				}
				break
			}
			out := make([]byte, mlen)
			copy(out, data[off:off+mlen])
			off += mlen
			n++
			select {
			case p.recvCh <- out:
			case <-p.ctx.Done():
				return
			}
		}
		p.ctr.UsefulRecv.Add(int64(len(data)))
		p.ctr.MessagesRecv.Add(int64(n))
	}
}

var _ transport.Pipe = (*Pipe)(nil)
var _ transport.Telemetry = (*Pipe)(nil)
