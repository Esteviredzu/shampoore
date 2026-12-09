package security

import (
	"errors"
	"fmt"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

var ErrClientKeyRequired = errors.New("secure-pipe: client identity requires an encryption password")

type ServerWrapOptions struct {
	Password         string
	UserID           string
	ResolvePassword  func(userID string) (string, error)
	RequireHandshake bool
}

func WrapClientPipe(inner transport.Pipe, password, userID string, log logging.ContextLogger) (transport.Pipe, error) {
	if inner == nil {
		return nil, errors.New("secure-pipe: inner pipe is nil")
	}
	password = strings.TrimSpace(password)
	userID = strings.TrimSpace(userID)
	if password == "" {
		if userID != "" {
			return nil, fmt.Errorf("%w: user %q", ErrClientKeyRequired, userID)
		}
		warnUnencrypted(log, "client")
		return inner, nil
	}
	return NewSecurePipeWithIdentity(inner, password, RoleClient, log, PipeIdentity{
		UserID: userID,
	})
}

func WrapClientTransport(inner transport.Transport, password, userID string, log logging.ContextLogger) (transport.Transport, error) {
	if inner == nil {
		return nil, errors.New("secure-pipe: inner transport is nil")
	}
	password = strings.TrimSpace(password)
	userID = strings.TrimSpace(userID)
	if password == "" {
		if userID != "" {
			return nil, fmt.Errorf("%w: user %q", ErrClientKeyRequired, userID)
		}
		warnUnencrypted(log, "client")
		return inner, nil
	}
	return wrapTransport(inner, password, RoleClient, log, PipeIdentity{
		UserID: userID,
	})
}

func WrapServerPipe(inner transport.Pipe, opts ServerWrapOptions, log logging.ContextLogger) (transport.Pipe, error) {
	if inner == nil {
		return nil, errors.New("secure-pipe: inner pipe is nil")
	}
	password := strings.TrimSpace(opts.Password)
	userID := strings.TrimSpace(opts.UserID)
	if opts.RequireHandshake {
		if opts.ResolvePassword == nil {
			return nil, errors.New("secure-pipe: server handshake requires a password resolver")
		}
		return NewSecurePipeWithIdentity(inner, password, RoleServer, log, PipeIdentity{
			UserID:           userID,
			ResolvePassword:  opts.ResolvePassword,
			RequireHandshake: true,
		})
	}
	if password == "" {
		warnUnencrypted(log, "server")
		return inner, nil
	}
	return NewSecurePipeWithIdentity(inner, password, RoleServer, log, PipeIdentity{
		UserID: userID,
	})
}

func WrapServerTransport(inner transport.Transport, opts ServerWrapOptions, log logging.ContextLogger) (transport.Transport, error) {
	if inner == nil {
		return nil, errors.New("secure-pipe: inner transport is nil")
	}
	password := strings.TrimSpace(opts.Password)
	userID := strings.TrimSpace(opts.UserID)
	if opts.RequireHandshake {
		if opts.ResolvePassword == nil {
			return nil, errors.New("secure-pipe: server handshake requires a password resolver")
		}
		return wrapTransport(inner, password, RoleServer, log, PipeIdentity{
			UserID:           userID,
			ResolvePassword:  opts.ResolvePassword,
			RequireHandshake: true,
		})
	}
	if password == "" {
		warnUnencrypted(log, "server")
		return inner, nil
	}
	return wrapTransport(inner, password, RoleServer, log, PipeIdentity{
		UserID: userID,
	})
}

func warnUnencrypted(log logging.ContextLogger, side string) {
	if log != nil {
		log.Warn("secure-pipe: no encryption password; " + side + " transport is NOT encrypted")
	}
}

func wrapTransport(inner transport.Transport, password, role string, log logging.ContextLogger, identity PipeIdentity) (transport.Transport, error) {
	pipe, err := NewSecurePipeWithIdentity(&transportPipe{t: inner}, password, role, log, identity)
	if err != nil {
		return nil, err
	}
	return &secureTransport{pipe: pipe, inner: inner, server: role == RoleServer}, nil
}
