package s3

import (
	"context"
	"sort"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
)

func (p *Pipe) scheduleDelete(key string) {
	if key == "" {
		return
	}
	p.deferMu.Lock()
	if p.pendingDelete == nil {
		p.pendingDelete = make(map[string]struct{})
	}
	if _, queued := p.pendingDelete[key]; queued {
		p.deferMu.Unlock()
		return
	}

	if len(p.pendingDelete) == maxPendingDeletes && p.logger != nil {
		p.logger.Warn(p.profile.nameOrDefault(), ": delete backlog reached ", maxPendingDeletes,
			" keys; the storage API is not keeping up")
	}
	p.pendingDelete[key] = struct{}{}
	p.deleteQueue = append(p.deleteQueue, key)
	p.deferMu.Unlock()
}

func (p *Pipe) isPendingDelete(key string) bool {
	p.deferMu.Lock()
	_, ok := p.pendingDelete[key]
	p.deferMu.Unlock()
	return ok
}

func (p *Pipe) pendingDeleteEmpty() bool {
	p.deferMu.Lock()
	empty := len(p.pendingDelete) == 0 && len(p.staleHistory) == 0
	p.deferMu.Unlock()
	return empty
}

func (p *Pipe) scheduleDeleteFromHistory() {
	p.deferMu.Lock()
	for len(p.staleHistory) > 0 {
		key := p.staleHistory[0]
		p.staleHistory = p.staleHistory[1:]
		if _, queued := p.pendingDelete[key]; queued {
			continue
		}
		p.pendingDelete[key] = struct{}{}
		p.deleteQueue = append(p.deleteQueue, key)
	}
	p.deferMu.Unlock()
}

func (p *Pipe) deleteEvery() time.Duration {
	base := time.Duration(p.cfg.DeleteFlushMs) * time.Millisecond
	if base <= 0 {
		base = 500 * time.Millisecond
	}
	if p.idleState() >= idle.Idle {
		if idleDeleteInterval > base {
			return idleDeleteInterval
		}
	}
	return base
}

func (p *Pipe) deleteLoop(ctx context.Context) {
	defer p.wg.Done()
	for {
		wait := p.deleteEvery()
		timer := time.NewTimer(jitterDuration(wait, 0.2, wait*4/5))
		select {
		case <-ctx.Done():
			timer.Stop()

			flushCtx, cancel := context.WithTimeout(context.Background(), p.requestTimeout())
			p.flushDeletes(flushCtx)
			cancel()
			return
		case <-p.deadCh:
			timer.Stop()
			return
		case <-p.deleteW:
			timer.Stop()
		case <-timer.C:
		}
		p.retryPendingDeletes(ctx)
	}
}

func (p *Pipe) retryPendingDeletes(ctx context.Context) {
	p.scheduleDeleteFromHistory()
	p.flushDeletes(ctx)
}

func (p *Pipe) flushDeletes(ctx context.Context) {
	batchSize := p.cfg.DeleteBatch
	if batchSize <= 0 {
		batchSize = 1
	}
	for {
		if ctx.Err() != nil {
			return
		}
		p.deferMu.Lock()
		n := batchSize
		if n > len(p.deleteQueue) {
			n = len(p.deleteQueue)
		}
		if n == 0 {
			p.deferMu.Unlock()
			return
		}
		batch := make([]string, n)
		copy(batch, p.deleteQueue[:n])
		p.deferMu.Unlock()

		reqCtx, cancel := context.WithTimeout(ctx, p.requestTimeout())
		err := p.store.RemoveObjects(reqCtx, p.cfg.Bucket, batch)
		cancel()
		if err != nil && !IsMissing(err) {

			if p.logger != nil {
				p.logger.Debug(p.profile.nameOrDefault(), ": delete batch (", len(batch), "): ", err)
			}
			return
		}

		p.deferMu.Lock()
		if len(p.deleteQueue) >= len(batch) {
			p.deleteQueue = append([]string(nil), p.deleteQueue[len(batch):]...)
		} else {
			p.deleteQueue = nil
		}
		for _, key := range batch {
			delete(p.pendingDelete, key)
		}
		p.deferMu.Unlock()
	}
}

func (p *Pipe) sweeperEnabled() bool {
	return p.cfg.ObjectTTLSeconds > 0 || p.cfg.maxBucketBytes() > 0
}

func (p *Pipe) sweepLoop(ctx context.Context) {
	defer p.wg.Done()
	interval := time.Duration(p.cfg.SweepIntervalMs) * time.Millisecond
	if interval <= 0 {
		interval = time.Minute
	}
	for {
		timer := time.NewTimer(jitterDuration(interval, 0.2, interval/2))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-p.deadCh:
			timer.Stop()
			return
		case <-timer.C:
		}
		p.sweepOnce(ctx)
	}
}

func (p *Pipe) sweepOnce(ctx context.Context) {
	listCtx, cancel := context.WithTimeout(ctx, p.requestTimeout())
	objects, err := p.store.ListObjects(listCtx, p.cfg.Bucket, ListOptions{
		Prefix:  p.writePrefix,
		MaxKeys: listPageCapKeys,
	})
	cancel()
	if err != nil && len(objects) == 0 {
		if p.logger != nil {
			p.logger.Debug(p.profile.nameOrDefault(), ": sweep list: ", err)
		}
		return
	}
	if len(objects) == 0 {
		return
	}

	now := time.Now()
	var ttl time.Duration
	if p.cfg.ObjectTTLSeconds > 0 {
		ttl = time.Duration(p.cfg.ObjectTTLSeconds) * time.Second
	}

	keys := make([]string, 0, len(objects))
	var total int64
	for _, obj := range objects {
		if p.active(obj.Key) {
			continue
		}
		if ttl > 0 {
			modified := time.Unix(0, obj.Modified)
			if !modified.IsZero() && now.Sub(modified) > ttl {
				keys = append(keys, obj.Key)
				continue
			}
		}
		total += obj.Size
	}

	if quota := p.cfg.maxBucketBytes(); quota > 0 && total > quota {
		sort.SliceStable(objects, func(i, j int) bool { return objects[i].Modified < objects[j].Modified })
		queued := make(map[string]struct{}, len(keys))
		for _, key := range keys {
			queued[key] = struct{}{}
		}
		for _, obj := range objects {
			if total <= quota {
				break
			}
			if p.active(obj.Key) {
				continue
			}
			if _, done := queued[obj.Key]; done {
				continue
			}
			keys = append(keys, obj.Key)
			queued[obj.Key] = struct{}{}
			total -= obj.Size
		}
	}

	for _, key := range keys {
		p.scheduleDelete(key)
	}
	if len(keys) > 0 {
		poke(p.deleteW)
		if p.logger != nil {
			p.logger.Debug(p.profile.nameOrDefault(), ": sweep queued ", len(keys), " objects")
		}
	}
}
