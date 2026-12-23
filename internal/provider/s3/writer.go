package s3

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/net/stealth"
)

const (
	busyCoalesceWindow = 100 * time.Millisecond
	maxCoalesceWindow  = 250 * time.Millisecond

	busyIdleAfter = 300 * time.Millisecond
)

func (p *Pipe) initializeWriteSeq(ctx context.Context) {
	if p.profile.KeySeq == nil || p.profile.ParseKeySeq == nil {
		return
	}
	listCtx, cancel := context.WithTimeout(ctx, cursorInitTimeout)
	defer cancel()
	objects, err := p.store.ListObjects(listCtx, p.cfg.Bucket, ListOptions{
		Prefix:  p.writePrefix,
		MaxKeys: listPageCapKeys,
	})
	if err != nil && len(objects) == 0 {
		if p.logger != nil {
			p.logger.Warn(p.profile.nameOrDefault(), ": write sequence init failed; starting from 1: ", err)
		}
		return
	}
	var highest uint64
	for _, obj := range objects {
		if seq, ok := p.profile.ParseKeySeq(p.writePrefix, obj.Key); ok {
			if seq > highest {
				highest = seq
			}
			continue
		}
		if seq, ok := parseLegacySeqKey(p.writePrefix, obj.Key); ok && seq > highest {
			highest = seq
		}
	}
	if highest == 0 {
		return
	}
	if highest >= seqKeyMax {

		highest = seqKeyMax - 1
	}

	if p.seq.Load() < highest {
		p.seq.Store(highest)
	}
	if p.logger != nil {
		p.logger.Debug(p.profile.nameOrDefault(), ": write sequence continues at ", highest+1)
	}
}

func (p *Pipe) trafficLive(now time.Time) bool {
	if len(p.sendCh) > 0 || len(p.jobs) > 0 || p.uploads.Load() > 0 {
		return true
	}
	if t := p.lastFrameAt.Load(); t != 0 {
		return now.Sub(time.Unix(0, t)) < busyIdleAfter
	}
	return false
}

func (p *Pipe) coalesceFurther(size, minB int, since, now time.Time) bool {
	if p.profile.ASAPFlush || size <= 0 || since.IsZero() || size >= minB {
		return false
	}
	elapsed := now.Sub(since)
	if elapsed <= 0 {
		return true
	}
	if elapsed >= maxCoalesceWindow || !p.trafficLive(now) {
		return false
	}
	projected := float64(size) / elapsed.Seconds() * maxCoalesceWindow.Seconds()
	return projected >= float64(minB)/4
}

func (p *Pipe) writerLoop(ctx context.Context) {
	defer p.wg.Done()

	minB := p.cfg.MinFileSizeKB * 1024
	maxB := p.cfg.MaxFileSizeKB * 1024
	window := p.profile.batchWindow(p.cfg.FlushMs)
	bundle := p.cfg.bundleMessages()

	capHint := maxB
	buf := make([]byte, 0, capHint)
	pending := 0
	var pendingSince time.Time

	sizeHint := func() int {
		if minB >= maxB {
			return minB
		}
		return minB + rand.Intn(maxB-minB+1)
	}
	target := sizeHint()

	timer := time.NewTimer(window)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()

	arm := func(d time.Duration) {
		if d <= 0 {
			d = window
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(d)
	}
	disarm := func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}

	commit := func() bool {
		if pending == 0 {
			return true
		}
		body := buf
		n := pending
		buf = make([]byte, 0, capHint)
		pending = 0
		pendingSince = time.Time{}
		job := &uploadJob{
			data: body,
			seq:  p.nextSeq(),
			rnd:  p.nextRand(),
		}
		job.key = p.profile.keyLayout(p.writePrefix, job.seq, job.rnd)
		p.markActive(job.key)
		select {
		case p.jobs <- job:
			p.ctr.MessagesSent.Add(int64(n))
			return true
		case <-ctx.Done():

			select {
			case p.jobs <- job:
				p.ctr.MessagesSent.Add(int64(n))
				return true
			case <-time.After(stopFlushTimeout):
				p.clearActive(job.key)
				return false
			}
		case <-p.deadCh:
			p.clearActive(job.key)
			return false
		}
	}

	for {
		select {
		case <-ctx.Done():
			commit()

			deadline := time.Now().Add(stopFlushTimeout)
			for len(p.jobs) > 0 && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			return
		case <-p.deadCh:
			return
		case msg := <-p.sendCh:
			if bundle {
				buf = AppendBatchFrame(buf, msg.data)
			} else {
				buf = append(buf, msg.data...)
			}
			p.queuedBytes.Add(-int64(len(msg.data)))
			p.lastFrameAt.Store(time.Now().UnixNano())
			poke(p.space)

			if pending == 0 {
				pendingSince = time.Now()
				arm(window)
			}
			pending++

			full := len(buf) >= target

			if full || (p.profile.ASAPFlush && len(p.sendCh) == 0) {
				if !commit() {
					return
				}
				target = sizeHint()
				disarm()
			}
		case <-timer.C:
			now := time.Now()
			if p.coalesceFurther(len(buf), minB, pendingSince, now) {
				wait := busyCoalesceWindow
				if remaining := maxCoalesceWindow - now.Sub(pendingSince); remaining < wait {
					wait = remaining
				}
				if wait > 0 {
					arm(wait)
					continue
				}
			}
			if !commit() {
				return
			}
			target = sizeHint()
			disarm()
		}
	}
}

func (p *Pipe) uploadWorker(ctx context.Context) {
	defer p.wg.Done()
	for {
		select {
		case <-ctx.Done():
			p.drainUploads()
			return
		case <-p.deadCh:
			p.drainUploads()
			return
		case job := <-p.jobs:
			p.uploads.Add(1)
			err := p.uploadRetrying(ctx, job)
			p.uploads.Add(-1)
			if err != nil {
				p.clearActive(job.key)
				p.noteSendError(err)
				p.failSession(fmt.Errorf("put object: %w", err))
				return
			}
		}
	}
}

func (p *Pipe) drainUploads() {
	deadline := time.Now().Add(stopFlushTimeout)
	for time.Now().Before(deadline) {
		select {
		case job := <-p.jobs:

			if err := p.uploadBackground(job); err != nil && p.logger != nil {
				p.logger.Debug(p.profile.nameOrDefault(), ": drain upload: ", err)
			}
		default:
			return
		}
	}
}

func (p *Pipe) uploadRetrying(ctx context.Context, job *uploadJob) error {
	for attempt := 0; ; attempt++ {
		err := p.upload(ctx, job)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil || p.networkCancelled(err) == false || attempt >= 3 {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-p.deadCh:
			return err
		case <-time.After(time.Duration(50*(attempt+1)) * time.Millisecond):
		}
	}
}

func (p *Pipe) networkCancelled(err error) bool {
	if err == nil {
		return false
	}
	if !errors.Is(err, context.Canceled) && !strings.Contains(err.Error(), "context canceled") {
		return false
	}

	return p.pipeContext().Err() == nil
}

func (p *Pipe) upload(ctx context.Context, job *uploadJob) error {
	reqCtx, cancel := p.s3Context(p.requestTimeout())
	defer cancel()
	if err := p.store.PutObject(reqCtx, p.cfg.Bucket, job.key, job.data, contentTypeFor(p.profile)); err != nil {
		return err
	}
	p.finishUpload(job)
	return nil
}

func (p *Pipe) uploadBackground(job *uploadJob) error {
	ctx, cancel := context.WithTimeout(context.Background(), stopFlushTimeout)
	defer cancel()
	if err := p.store.PutObject(ctx, p.cfg.Bucket, job.key, job.data, contentTypeFor(p.profile)); err != nil {
		return err
	}
	p.finishUpload(job)
	return nil
}

func (p *Pipe) finishUpload(job *uploadJob) {
	p.clearActive(job.key)
	p.noteSuccess(false)
	p.ctr.NetworkSent.Add(int64(len(job.data)))
	p.lastWrite.Store(time.Now().UnixNano())
}

func contentTypeFor(Profile) string { return "application/octet-stream" }

func jitterDuration(base time.Duration, spread float64, min time.Duration) time.Duration {
	return stealth.Jitter(stealth.JitterSpec{Base: base, Spread: spread, Min: min, Max: base + base/4})
}
