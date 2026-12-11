package app

import (
	"context"
)

type Provider interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

type NotifyProvider interface {
	NotifyNetworkChanged()
}
