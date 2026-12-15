package muxproxy

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/Esteviredzu/shampoore/internal/multiplexing"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

const (
	udpOpenBudget = 20 * time.Second

	udpOpenInitialDelay = 100 * time.Millisecond
	udpOpenMaxDelay     = 2 * time.Second
)

var udpOpenSleep = func(d time.Duration) {
	time.Sleep(d)
}

func openDatagramStream(mux multiplexing.StreamMultiplexer, host string, port int) (multiplexing.Stream, error) {
	deadline := time.Now().Add(udpOpenBudget)
	delay := udpOpenInitialDelay
	var lastErr error
	for {
		openCtx, cancel := withTimeout(context.Background(), udpTimeout)
		stream, err := mux.OpenStream(openCtx, map[string]any{
			"host": host,
			"port": port,
			"udp":  true,
		})
		cancel()
		if err == nil {
			return stream, nil
		}
		lastErr = err
		if !retryableOpenError(err) {
			return nil, err
		}
		if time.Now().Add(delay).After(deadline) {
			return nil, lastErr
		}
		udpOpenSleep(delay)
		if delay *= 2; delay > udpOpenMaxDelay {
			delay = udpOpenMaxDelay
		}
	}
}

func retryableOpenError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, transport.ErrTransportReset) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, context.Canceled) {
		return true
	}
	message := strings.ToLower(err.Error())
	for _, needle := range []string{
		"hello handshake is still pending",
		"multiplexer is not started",
		"no subflow",
		"all subflows dead",
		"transport reset",
		"not started",
	} {
		if strings.Contains(message, needle) {
			return true
		}
	}
	return false
}
