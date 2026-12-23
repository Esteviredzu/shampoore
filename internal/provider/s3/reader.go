package s3

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/Esteviredzu/shampoore/internal/idle"
)

const (
	pollBurstFloor = 25 * time.Millisecond
	pollBurstPolls = 6

	listErrorBackoffBase  = 500 * time.Millisecond
	listErrorBackoffMax   = 15 * time.Second
	listErrorLogInterval  = 15 * time.Second
	listErrorDegradeAfter = 3

	idlePollDelay      = 2 * time.Second
	deepIdlePollDelay  = 10 * time.Second
	idleRescanDelay    = 30 * time.Second
	deepIdleRescan     = 60 * time.Second
	idleDeleteInterval = 10 * time.Second

	maxInlineFetchBytes = 8 << 20
	listPageCapKeys     = 4000

	maxPendingDeletes = 8192

	speculateRounds = 8

	speculateListEveryMisses = 4

	maxContiguousGap = 64
)

var RescanInterval = 2 * time.Second

var QuietPollAfter = 5 * time.Second

type listedObject struct {
	key      string
	size     int64
	modified time.Time
}

type fetchResult struct {
	obj  listedObject
	msgs [][]byte
	err  error

	missing bool

	objectErr bool
}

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
		if idleRescanDelay > RescanInterval {
			return idleRescanDelay
		}
	case idle.DeepIdle:
		if deepIdleRescan > RescanInterval {
			return deepIdleRescan
		}
	}
	return RescanInterval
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

func (p *Pipe) burstPolls() int {
	if p != nil && p.profile.PollBurstPolls > 0 {
		return p.profile.PollBurstPolls
	}
	return pollBurstPolls
}

func (p *Pipe) burstFloor() time.Duration {
	if p != nil && p.profile.PollBurstFloor > 0 {
		return p.profile.PollBurstFloor
	}
	return pollBurstFloor
}

func (p *Pipe) quietAfter() time.Duration {
	if p != nil && p.profile.QuietPollAfter > 0 {
		return p.profile.QuietPollAfter
	}
	return QuietPollAfter
}

func (p *Pipe) receiveLoop(ctx context.Context) {
	defer p.wg.Done()

	base := time.Duration(p.cfg.PollIntervalMs) * time.Millisecond
	if base <= 0 {
		base = DefaultPollIntervalMs * time.Millisecond
	}
	if base > MaxPollIntervalMs*time.Millisecond {
		base = MaxPollIntervalMs * time.Millisecond
	}
	if floor := p.profile.minPollInterval(); base < floor {
		base = floor
	}

	delay := base
	errorDelay := time.Duration(0)
	inError := false
	lastProgress := time.Now()
	burst := 0
	p.activityOrigin = lastProgress

	poll := func() bool {
		if p.idleHead(lastProgress) {
			p.rescanReadHead()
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
			delay = errorDelay + jitterDuration(errorDelay/2, 0.5, 0)
			return true
		}
		if !inError {
			p.retryGate.Stable(p.retryKey)
		}
		p.noteSuccess(true)
		inError = false
		errorDelay = 0
		maxDelay := MaxPollIntervalMs * time.Millisecond

		step := base / 4
		if step <= 0 {
			step = 10 * time.Millisecond
		}
		if delivered > 0 {

			delay = 0
			lastProgress = time.Now()
			burst = p.burstPolls()
			return true
		}
		if burst > 0 {
			burst--
			delay = p.burstFloor()
		} else {
			if delay < base {
				delay = base
			}
			if p.quietFor(time.Now()) >= p.quietAfter() {
				delay += step
				if delay > maxDelay {
					delay = maxDelay
				}
			} else {
				delay = base
			}
		}
		if p.sawTraffic.Load() && DownloadSilenceLimit > 0 && time.Since(lastProgress) >= DownloadSilenceLimit {
			p.failSession(fmt.Errorf("downlink silent for %s", DownloadSilenceLimit))
			return false
		}
		return true
	}

	for {
		if !poll() {
			return
		}

		if delay <= 0 {

			continue
		}
		wait := delay
		if inError {
			if wait < listErrorBackoffBase {
				wait = listErrorBackoffBase
			}
			wait = jitterDuration(wait, 0.2, wait)
		} else {
			if p.idleState() >= idle.Idle {
				wait = p.pollDelayFor(wait)
			}
			if wait > MaxPollIntervalMs*time.Millisecond {
				wait = MaxPollIntervalMs * time.Millisecond
			}
			floor := base
			if burst > 0 {
				floor = p.burstFloor()
			}
			wait = jitterDuration(wait, 0.2, floor)
		}
		if wait <= 0 {
			continue
		}

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-p.deadCh:
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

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
			return 0, fmt.Errorf("read cursor unavailable")
		}
		p.headMu.Lock()
		if !p.initialized {
			p.headMu.Unlock()
			return 0, fmt.Errorf("read cursor unavailable")
		}
		startAfter = p.lastKey
		p.headMu.Unlock()
	}

	delivered := 0
	if p.profile.Predictable() {
		n, drained := p.speculate(ctx)
		delivered += n

		if drained && !p.shouldListAfterSpeculation(delivered > 0) {
			return delivered, nil
		}
		p.headMu.Lock()
		startAfter = p.lastKey
		p.headMu.Unlock()
	}

	listCtx, cancelList := p.s3Context(p.requestTimeout())
	objects, listErr := p.store.ListObjects(listCtx, p.cfg.Bucket, ListOptions{
		Prefix:     p.readPrefix,
		StartAfter: startAfter,
		MaxKeys:    listPageCapKeys,
	})
	cancelList()
	if listErr != nil && len(objects) == 0 {
		return delivered, listErr
	}
	if len(objects) == 0 {
		return delivered, nil
	}

	sort.Slice(objects, func(i, j int) bool { return objects[i].Key < objects[j].Key })

	listed := make([]listedObject, 0, len(objects))
	keep := make(map[string]struct{}, len(objects))
	for _, obj := range objects {
		if startAfter != "" && obj.Key <= startAfter {
			continue
		}
		if p.isPendingDelete(obj.Key) {
			continue
		}
		listed = append(listed, listedObject{
			key:      obj.Key,
			size:     obj.Size,
			modified: time.Unix(0, obj.Modified),
		})
		keep[obj.Key] = struct{}{}
	}
	p.pruneDeferred(keep)
	if len(listed) == 0 {
		return delivered, nil
	}
	listed = p.contiguousListed(listed, startAfter)

	for _, res := range p.fetchInOrder(ctx, listed) {
		if ctx.Err() != nil {
			return delivered, nil
		}
		if res.err != nil {
			switch {
			case res.missing:

				if !p.deferMissing(res.obj) {
					break
				}
				p.logMissing(res.obj.key)
				p.advanceReadHead(res.obj.key)
				continue
			case res.objectErr:

				if !p.deferOrDrop(res.obj, res.err.Error()) {
					break
				}
				p.scheduleDelete(res.obj.key)
				p.advanceReadHead(res.obj.key)
				continue
			}
			return delivered, res.err
		}
		if !p.deliver(res.msgs) {
			break
		}
		p.clearDeferred(res.obj.key)
		p.advanceReadHead(res.obj.key)
		delivered += len(res.msgs)
		if p.cfg.deleteOnRead() {
			p.scheduleDelete(res.obj.key)
		}
	}
	if delivered > 0 {
		poke(p.deleteW)
	}
	return delivered, nil
}

func (p *Pipe) speculate(ctx context.Context) (int, bool) {
	delivered := 0
	for round := 0; round < speculateRounds; round++ {
		if ctx.Err() != nil {
			return delivered, true
		}
		n, complete := p.speculateWindow(ctx)
		delivered += n
		if !complete {
			return delivered, true
		}

	}
	return delivered, false
}

func (p *Pipe) speculateWindow(ctx context.Context) (int, bool) {
	if !p.profile.Predictable() {
		return 0, false
	}
	count := p.profile.SpeculativeFetches
	base, ok := p.specSeq()
	if !ok {
		return 0, false
	}
	objects := make([]listedObject, 0, count)
	for i := 1; i <= count; i++ {
		key := p.profile.KeySeq(p.readPrefix, base+uint64(i))
		if key == "" {
			break
		}

		objects = append(objects, listedObject{key: key})
	}
	if len(objects) == 0 {
		return 0, false
	}

	workers := p.cfg.FetchWorkers
	if workers < 1 {
		workers = 1
	}
	results := p.fetchWindow(ctx, objects, workers)

	delivered := 0
	complete := len(results) == len(objects)
	for _, res := range results {
		if res.err != nil {
			complete = false
			break
		}
		if !p.deliver(res.msgs) {
			return delivered, false
		}
		p.clearDeferred(res.obj.key)
		p.advanceReadHead(res.obj.key)
		delivered += len(res.msgs)
		if p.cfg.deleteOnRead() {
			p.scheduleDelete(res.obj.key)
		}
	}
	if delivered > 0 {
		poke(p.deleteW)
	}
	return delivered, complete
}

func (p *Pipe) specSeq() (uint64, bool) {
	p.headMu.Lock()
	last := p.lastKey
	p.headMu.Unlock()
	if last == "" || p.profile.ParseKeySeq == nil {
		return 0, false
	}
	return p.profile.ParseKeySeq(p.readPrefix, last)
}

func (p *Pipe) shouldListAfterSpeculation(delivered bool) bool {
	if delivered {
		p.specEmpty.Store(0)
		return false
	}
	n := p.specEmpty.Add(1)
	return n == 1 || n%speculateListEveryMisses == 0
}

func (p *Pipe) contiguousListed(listed []listedObject, startAfter string) []listedObject {
	if len(listed) == 0 || p.profile.ParseKeySeq == nil || startAfter == "" {
		return listed
	}
	expect, ok := p.profile.ParseKeySeq(p.readPrefix, startAfter)
	if !ok {
		return listed
	}
	for i, obj := range listed {
		seq, ok := p.profile.ParseKeySeq(p.readPrefix, obj.key)
		if !ok {
			return listed
		}
		switch {
		case seq == expect+1:
			expect = seq
		case seq > expect+1:
			if seq-expect-1 > maxContiguousGap || p.gapAge(expect+1) > IncompleteBatchGrace {
				if p.logger != nil {
					p.logger.Warn(p.profile.nameOrDefault(), ": stepping over a sequence hole (", expect+1, "..", seq-1, ")")
				}
				p.clearGap()
				return listed
			}
			return listed[:i]
		default:

		}
	}
	p.clearGap()
	return listed
}

func (p *Pipe) gapAge(expected uint64) time.Duration {
	p.gapMu.Lock()
	defer p.gapMu.Unlock()
	if p.gapKey != expected || p.gapAt.IsZero() {
		p.gapKey = expected
		p.gapAt = time.Now()
		return 0
	}
	return time.Since(p.gapAt)
}

func (p *Pipe) clearGap() {
	p.gapMu.Lock()
	p.gapAt = time.Time{}
	p.gapKey = 0
	p.gapMu.Unlock()
}

func (p *Pipe) fetchInOrder(ctx context.Context, objects []listedObject) []fetchResult {
	window := p.cfg.FetchWindow
	workers := p.cfg.FetchWorkers
	if workers < 1 {
		workers = 1
	}
	if window < workers {
		window = workers
	}
	if window < 1 {
		window = 1
	}
	if window > maxFetchWindow {
		window = maxFetchWindow
	}

	if maxObject := p.cfg.MaxFileSizeKB * 1024; maxObject > 0 {
		if budget := maxInlineFetchBytes / int64(maxObject); budget > 0 {
			if int64(window) > budget {
				window = int(budget)
			}
		} else {
			window = 1
		}
	}
	if window < 1 {
		window = 1
	}

	out := make([]fetchResult, 0, len(objects))
	for start := 0; start < len(objects); start += window {
		if ctx.Err() != nil {
			break
		}
		end := start + window
		if end > len(objects) {
			end = len(objects)
		}
		batch := p.fetchWindow(ctx, objects[start:end], workers)
		hole := false
		for _, res := range batch {
			out = append(out, res)
			if res.err != nil {
				hole = true
				break
			}
		}
		if hole {
			break
		}
	}
	return out
}

func (p *Pipe) fetchWindow(ctx context.Context, objects []listedObject, workers int) []fetchResult {
	results := make([]fetchResult, len(objects))
	done := make([]bool, len(objects))
	if workers > len(objects) {
		workers = len(objects)
	}
	if workers <= 1 {
		for i, obj := range objects {
			if ctx.Err() != nil {
				return results[:i]
			}
			results[i] = p.fetchOne(ctx, obj)
			done[i] = true
			if results[i].err != nil {
				return results[:i+1]
			}
		}
		return results
	}

	idx := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range idx {
				results[i] = p.fetchOne(ctx, objects[i])
				done[i] = true
			}
		}()
	}

	go func() {
		defer close(idx)
		for i := range objects {
			select {
			case idx <- i:
			case <-ctx.Done():
				return
			case <-p.deadCh:
				return
			}
		}
	}()

	wg.Wait()

	for i := range results {
		if !done[i] || results[i].err != nil {
			if !done[i] {
				return results[:i]
			}
			return results[:i+1]
		}
	}
	return results
}

func (p *Pipe) fetchOne(ctx context.Context, obj listedObject) fetchResult {
	limit := p.maxObjectReadBytes()
	res := fetchResult{obj: obj}
	if obj.size > limit {
		res.err = fmt.Errorf("object too large (%d bytes)", obj.size)
		res.objectErr = true
		return res
	}
	readCtx, cancelRead := p.s3Context(p.requestTimeout())
	data, err := p.store.GetObject(readCtx, p.cfg.Bucket, obj.key, limit)
	cancelRead()
	if err != nil {
		if IsMissing(err) {
			res.err = err
			res.missing = true
			return res
		}
		res.err = err
		return res
	}
	if int64(len(data)) > limit {
		res.err = fmt.Errorf("object too large (%d bytes)", len(data))
		res.objectErr = true
		return res
	}
	if obj.size > 0 && int64(len(data)) != obj.size {
		res.err = fmt.Errorf("size mismatch (%d != %d)", len(data), obj.size)
		res.objectErr = true
		return res
	}
	msgs, err := ParseBatch(data, MaxBatchMessageSize)
	if err != nil {
		res.err = err
		res.objectErr = true
		return res
	}
	p.ctr.NetworkRecv.Add(int64(len(data)))
	res.msgs = msgs
	return res
}

func (p *Pipe) deliver(msgs [][]byte) bool {
	for _, msg := range msgs {
		p.ctr.UsefulRecv.Add(int64(len(msg)))
		p.ctr.MessagesRecv.Add(1)
		select {
		case p.recvCh <- msg:
			p.sawTraffic.Store(true)
			p.lastDeliveredAt.Store(time.Now().UnixNano())
		case <-p.pipeContext().Done():
			return false
		case <-p.deadCh:
			return false
		}
	}
	return true
}

func (p *Pipe) advanceReadHead(key string) {
	p.headMu.Lock()
	if key > p.lastKey {
		p.lastKey = key
	}
	p.headMu.Unlock()
}

func (p *Pipe) deferMissing(obj listedObject) bool {
	return p.deferOrDrop(obj, "listed but not readable yet")
}

func (p *Pipe) logMissing(key string) {
	if p.logger != nil {
		p.logger.Warn(p.profile.nameOrDefault(), ": object ", key,
			" stayed unreadable past the grace period; stepping over it")
	}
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
	if state.attempts > IncompleteBatchMaxTries {
		return true
	}
	since := state.firstSeen
	if !modified.IsZero() {
		since = modified
	}
	return time.Since(since) > IncompleteBatchGrace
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
			p.logger.Warn(p.profile.nameOrDefault(), ": dropping undeliverable object ",
				obj.key, " (", reason, ")")
		}
		return true
	}
	if p.logger != nil {
		p.logger.Debug(p.profile.nameOrDefault(), ": deferring object ", obj.key, " (", reason, ")")
	}
	return false
}

func (p *Pipe) initializeReadCursor(ctx context.Context) (bool, error) {
	last, history, ok, err := p.initReadHead(ctx)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, fmt.Errorf("read cursor unavailable")
	}
	p.headMu.Lock()
	if p.initialized {
		p.headMu.Unlock()
		return true, nil
	}
	p.initialized = true
	p.headMu.Unlock()

	skipHistory := len(history) > ExistingHistorySkipThreshold || p.role != RoleServer
	if !skipHistory {
		for _, obj := range history {
			if ctx.Err() != nil {
				break
			}
			res := p.fetchOne(ctx, obj)
			if res.err != nil {
				break
			}
			if !p.deliver(res.msgs) {
				break
			}
			p.advanceReadHead(obj.key)
			if p.cfg.deleteOnRead() {
				p.scheduleDelete(obj.key)
			}
		}
		poke(p.deleteW)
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
		p.logger.Info(p.profile.nameOrDefault(), ": skipped ", len(history), " existing objects up to ", last)
	}
	return true, nil
}

func (p *Pipe) initReadHead(ctx context.Context) (string, []listedObject, bool, error) {
	listCtx, cancel := p.s3Context(p.requestTimeout())
	defer cancel()

	objects, err := p.store.ListObjects(listCtx, p.cfg.Bucket, ListOptions{
		Prefix:  p.readPrefix,
		MaxKeys: listPageCapKeys,
	})
	if err != nil && len(objects) == 0 {
		return "", nil, false, err
	}
	if len(objects) == 0 {
		return "", nil, true, nil
	}
	sort.Slice(objects, func(i, j int) bool { return objects[i].Key < objects[j].Key })
	history := make([]listedObject, 0, len(objects))
	for _, obj := range objects {
		history = append(history, listedObject{
			key:      obj.Key,
			size:     obj.Size,
			modified: time.Unix(0, obj.Modified),
		})
	}
	return history[len(history)-1].key, history, true, nil
}
