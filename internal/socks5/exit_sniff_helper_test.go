package socks5

import (
	"crypto/tls"
	"net"
)

func tlsHandshake(conn net.Conn, serverName string) error {
	return tls.Client(conn, &tls.Config{
		ServerName:         serverName,
		InsecureSkipVerify: true,
		MinVersion:         tls.VersionTLS12,
	}).Handshake()
}
