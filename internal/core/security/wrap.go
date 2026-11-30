package security

import (
	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/transport"
)

func WrapPipeWithIdentity(inner transport.Pipe, password, role string, logger logging.ContextLogger, identity PipeIdentity) (transport.Pipe, error) {
	if password == "" {
		warnUnencrypted(logger, "pipe")
		return inner, nil
	}
	return NewSecurePipeWithIdentity(inner, password, role, logger, identity)
}
