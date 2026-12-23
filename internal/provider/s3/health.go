package s3

import (
	"fmt"
	"time"

	"github.com/Esteviredzu/shampoore/internal/transport"
)

func (p *Pipe) noteListError(err error) { p.noteError("list objects", true, err) }
func (p *Pipe) noteSendError(err error) { p.noteError("put object", false, err) }

func (p *Pipe) noteError(kind string, list bool, err error) {
	if err == nil {
		err = fmt.Errorf("storage error")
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
		p.logger.Warn(p.profile.nameOrDefault(), ": ", kind, " under ", p.readPrefix, ": ", err)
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
		err = fmt.Errorf("storage error")
	}
	wrapped := fmt.Errorf("%w: %s: list objects: %v", transport.ErrPipeReset, p.profile.nameOrDefault(), err)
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
