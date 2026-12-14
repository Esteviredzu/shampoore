package netdial

import (
	"context"
	"errors"
	"net"
	"strings"

	"github.com/pion/transport/v5"
	"github.com/pion/transport/v5/stdnet"
)

var tunInterfacePrefixes = []string{
	"tun", "tap", "utun", "shampoore", "wg", "ppp", "ipsec", "zt", "tailscale",
}

func IsTUNInterface(name string) bool {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" {
		return false
	}
	for _, prefix := range tunInterfacePrefixes {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

type Net struct {
	*stdnet.Net
}

func NewPionNet() (*Net, error) {
	base, err := stdnet.NewNet()
	if err != nil {
		return nil, err
	}
	return &Net{Net: base}, nil
}

func (n *Net) lookupIP(ctx context.Context, host string) ([]net.IPAddr, error) {
	r := platformResolver()
	if r == nil {
		return net.DefaultResolver.LookupIPAddr(ctx, host)
	}
	return r.LookupIPAddr(ctx, host)
}

func (n *Net) InterfaceFilter() func(string) bool {
	return func(name string) bool { return !IsTUNInterface(name) }
}

func addrOrAny(addr net.Addr) string {
	if addr == nil {
		return ":0"
	}
	return addr.String()
}

func (n *Net) ListenPacket(network, address string) (net.PacketConn, error) {
	lc := net.ListenConfig{Control: Control}
	return lc.ListenPacket(context.Background(), network, address)
}

func (n *Net) ListenUDP(network string, laddr *net.UDPAddr) (transport.UDPConn, error) {
	lc := net.ListenConfig{Control: Control}
	pc, err := lc.ListenPacket(context.Background(), network, addrOrAny(laddr))
	if err != nil {
		return nil, err
	}
	uc, ok := pc.(*net.UDPConn)
	if !ok {
		return nil, errors.Join(errors.New("netdial: listener is not a UDP connection"), pc.Close())
	}
	return uc, nil
}

func (n *Net) ListenTCP(network string, laddr *net.TCPAddr) (transport.TCPListener, error) {
	lc := net.ListenConfig{Control: Control}
	ln, err := lc.Listen(context.Background(), network, addrOrAny(laddr))
	if err != nil {
		return nil, err
	}
	tl, ok := ln.(*net.TCPListener)
	if !ok {
		return nil, errors.Join(errors.New("netdial: listener is not a TCP listener"), ln.Close())
	}
	return tcpListener{TCPListener: tl}, nil
}

func (n *Net) Dial(network, address string) (net.Conn, error) {
	d := net.Dialer{Control: Control}
	return d.Dial(network, address)
}

func (n *Net) DialUDP(network string, laddr, raddr *net.UDPAddr) (transport.UDPConn, error) {
	d := net.Dialer{Control: Control}
	if laddr != nil {
		d.LocalAddr = laddr
	}
	c, err := d.Dial(network, addrOrAny(raddr))
	if err != nil {
		return nil, err
	}
	uc, ok := c.(*net.UDPConn)
	if !ok {
		return nil, errors.Join(errors.New("netdial: connection is not a UDP connection"), c.Close())
	}
	return uc, nil
}

func (n *Net) DialTCP(network string, laddr, raddr *net.TCPAddr) (transport.TCPConn, error) {
	d := net.Dialer{Control: Control}
	if laddr != nil {
		d.LocalAddr = laddr
	}
	c, err := d.Dial(network, addrOrAny(raddr))
	if err != nil {
		return nil, err
	}
	tc, ok := c.(*net.TCPConn)
	if !ok {
		return nil, errors.Join(errors.New("netdial: connection is not a TCP connection"), c.Close())
	}
	return tc, nil
}

func (n *Net) ResolveIPAddr(network, address string) (*net.IPAddr, error) {
	if ip := net.ParseIP(address); ip != nil {
		return &net.IPAddr{IP: ip}, nil
	}
	ips, err := n.lookupIP(context.Background(), address)
	if err != nil {
		return nil, err
	}
	if len(ips) == 0 {
		return nil, &net.AddrError{Err: "no such host", Addr: address}
	}
	return &ips[0], nil
}

func (n *Net) ResolveUDPAddr(network, address string) (*net.UDPAddr, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	portNum, err := net.DefaultResolver.LookupPort(context.Background(), "udp", port)
	if err != nil {
		return nil, err
	}
	ip, err := n.resolveFirstIP(host)
	if err != nil {
		return nil, err
	}
	return &net.UDPAddr{IP: ip, Port: portNum}, nil
}

func (n *Net) ResolveTCPAddr(network, address string) (*net.TCPAddr, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	portNum, err := net.DefaultResolver.LookupPort(context.Background(), "tcp", port)
	if err != nil {
		return nil, err
	}
	ip, err := n.resolveFirstIP(host)
	if err != nil {
		return nil, err
	}
	return &net.TCPAddr{IP: ip, Port: portNum}, nil
}

func (n *Net) resolveFirstIP(host string) (net.IP, error) {
	host = strings.Trim(host, "[]")
	if host == "" {
		return nil, nil
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip, nil
	}
	ips, err := n.lookupIP(context.Background(), host)
	if err != nil {
		return nil, err
	}
	if len(ips) == 0 {
		return nil, &net.AddrError{Err: "no such host", Addr: host}
	}
	return ips[0].IP, nil
}

type tcpListener struct {
	*net.TCPListener
}

func (l tcpListener) AcceptTCP() (transport.TCPConn, error) {
	return l.TCPListener.AcceptTCP()
}

var _ transport.Net = (*Net)(nil)
