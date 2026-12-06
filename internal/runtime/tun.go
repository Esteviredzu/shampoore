//go:build linux && !android

package runtime

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"syscall"
	"unsafe"

	"github.com/xjasonlyu/tun2socks/v2/engine"

	"github.com/Esteviredzu/shampoore/internal/multiplexing"
)

const (
	iffTun    = 0x0001
	iffNoPI   = 0x1000
	tunsetiff = 0x400454ca
)

type ifreq struct {
	Name  [16]byte
	Flags uint16
	pad   [22]byte
}

func createTUN(name string, mtu int) (*os.File, error) {
	fd, err := syscall.Open("/dev/net/tun", syscall.O_RDWR|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open /dev/net/tun: %w", err)
	}

	var req ifreq
	copy(req.Name[:], name)
	req.Flags = iffTun | iffNoPI

	_, _, errno := syscall.Syscall(
		syscall.SYS_IOCTL,
		uintptr(fd),
		uintptr(tunsetiff),
		uintptr(unsafe.Pointer(&req)),
	)
	if errno != 0 {
		syscall.Close(fd)
		return nil, fmt.Errorf("TUNSETIFF: %v", errno)
	}

	return os.NewFile(uintptr(fd), "/dev/net/tun"), nil
}

func StartTUN(ctx context.Context, cfg TUNConfig, m multiplexing.StreamMultiplexer) error {
	if cfg.Name == "" {
		cfg.Name = "shampoore0"
	}
	if cfg.MTU == 0 {
		cfg.MTU = 1500
	}
	if cfg.Inet4 == "" {
		cfg.Inet4 = "172.19.0.1/30"
	}
	if len(cfg.DNSServers) == 0 {
		cfg.DNSServers = []string{"1.1.1.1:53", "8.8.8.8:53"}
	}

	file, err := createTUN(cfg.Name, cfg.MTU)
	if err != nil {
		return fmt.Errorf("create tun: %w", err)
	}
	defer file.Close()
	fd := file.Fd()

	manager := newRouteManager(cfg)
	if err := manager.start(ctx); err != nil {
		manager.stop()
		return err
	}
	defer manager.stop()

	_ = m

	key := &engine.Key{
		Device:   fmt.Sprintf("fd://%d", fd),
		MTU:      cfg.MTU,
		Proxy:    "mux://",
		LogLevel: "error",
	}
	engine.Insert(key)
	engine.Start()
	defer engine.Stop()

	log.Printf("tun: started on %s (fd=%d), mtu=%d, addr=%s",
		cfg.Name, fd, cfg.MTU, cfg.Inet4)

	<-ctx.Done()
	log.Println("tun: stopping")
	return nil
}

func StartTUNFD(ctx context.Context, fd int, mtu int) (<-chan error, error) {
	return nil, errors.New("tun/linux: StartTUNFD is not supported; use StartTUN")
}
