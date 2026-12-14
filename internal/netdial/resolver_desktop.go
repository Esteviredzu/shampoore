//go:build !android

package netdial

import (
	"context"
	"net"
)

func platformResolver() *net.Resolver {
	return &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			return DialContext(ctx, network, address)
		},
	}
}

func installPlatformDefaultResolver() {
	net.DefaultResolver = platformResolver()
}
