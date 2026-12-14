//go:build android

package netdial

import "net"

func platformResolver() *net.Resolver { return nil }

func installPlatformDefaultResolver() {}
