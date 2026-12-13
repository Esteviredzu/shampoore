package sniff

import (
	"bytes"
	"errors"
	"strings"
)

type Protocol uint8

const (
	ProtocolUnknown Protocol = iota

	ProtocolTLS

	ProtocolHTTP1

	ProtocolHTTP2
)

func (p Protocol) String() string {
	switch p {
	case ProtocolTLS:
		return "tls"
	case ProtocolHTTP1:
		return "http/1"
	case ProtocolHTTP2:
		return "http/2"
	}
	return "unknown"
}

type Result struct {
	Protocol Protocol

	Host string

	NeedMore bool
}

var ErrNotSniffable = errors.New("sniff: unrecognized protocol")

const (
	MinBytes = 5

	recordTypeHandshake  = 0x16
	handshakeClientHello = 0x01

	http2Preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
)

func Sniff(data []byte) (Result, error) {
	if len(data) == 0 {
		return Result{NeedMore: true}, nil
	}
	if len(data) >= len(http2Preface) && string(data[:len(http2Preface)]) == http2Preface {

		return Result{Protocol: ProtocolHTTP2}, nil
	}
	if isHTTP2Prefix(data) {
		return Result{NeedMore: true}, nil
	}

	switch data[0] {
	case recordTypeHandshake:
		host, needMore, err := tlsServerName(data)
		if err != nil {
			if needMore {
				return Result{Protocol: ProtocolTLS, NeedMore: true}, nil
			}

			return Result{Protocol: ProtocolTLS}, nil
		}
		return Result{Protocol: ProtocolTLS, Host: host, NeedMore: needMore}, nil
	}

	if looksLikeHTTP(data) {
		host, needMore, err := httpRequestHost(data)
		if err != nil {
			if needMore {
				return Result{Protocol: ProtocolHTTP1, NeedMore: true}, nil
			}
			return Result{Protocol: ProtocolHTTP1}, nil
		}
		return Result{Protocol: ProtocolHTTP1, Host: host, NeedMore: needMore}, nil
	}
	if isHTTPPrefix(data) {
		return Result{NeedMore: true}, nil
	}
	return Result{}, ErrNotSniffable
}

func isHTTP2Prefix(data []byte) bool {
	return len(data) < len(http2Preface) && strings.HasPrefix(http2Preface, string(data))
}

func isHTTPPrefix(data []byte) bool {
	for _, b := range data {
		if b < 0x20 && b != '\r' && b != '\n' && b != '\t' {
			return false
		}
	}
	return len(data) < 8
}

func looksLikeHTTP(data []byte) bool {
	for i := 0; i < len(data) && i < 16; i++ {
		b := data[i]
		if b == ' ' {
			return i > 0
		}
		if b < 'A' || b > 'Z' {
			return false
		}
	}
	return len(data) < 16
}

func tlsServerName(data []byte) (host string, needMore bool, err error) {
	if len(data) < 5 {
		return "", true, nil
	}
	if data[0] != recordTypeHandshake {
		return "", false, ErrNotSniffable
	}
	recordLen := int(data[3])<<8 | int(data[4])
	if recordLen == 0 || recordLen > 1<<16 {
		return "", false, ErrNotSniffable
	}
	if len(data) < 5+recordLen {
		return "", true, nil
	}
	body := data[5 : 5+recordLen]

	if len(body) < 4 {
		return "", true, nil
	}
	if body[0] != handshakeClientHello {

		return "", false, ErrNotSniffable
	}
	hsLen := int(body[1])<<16 | int(body[2])<<8 | int(body[3])
	if hsLen == 0 || hsLen > 1<<16 {
		return "", false, ErrNotSniffable
	}
	if len(body) < 4+hsLen {
		return "", true, nil
	}
	hello := body[4 : 4+hsLen]
	return clientHelloServerName(hello)
}

func clientHelloServerName(hello []byte) (string, bool, error) {

	pos := 34
	if len(hello) < pos {
		return "", true, nil
	}

	if pos >= len(hello) {
		return "", true, nil
	}
	sessionLen := int(hello[pos])
	pos++
	if len(hello) < pos+sessionLen {
		return "", true, nil
	}
	pos += sessionLen

	if len(hello) < pos+2 {
		return "", true, nil
	}
	cipherLen := int(hello[pos])<<8 | int(hello[pos+1])
	pos += 2
	if len(hello) < pos+cipherLen {
		return "", true, nil
	}
	pos += cipherLen

	if pos >= len(hello) {
		return "", true, nil
	}
	compLen := int(hello[pos])
	pos++
	if len(hello) < pos+compLen {
		return "", true, nil
	}
	pos += compLen

	if len(hello) < pos+2 {

		return "", false, nil
	}
	extLen := int(hello[pos])<<8 | int(hello[pos+1])
	pos += 2
	if len(hello) < pos+extLen {
		return "", true, nil
	}
	exts := hello[pos : pos+extLen]

	for len(exts) > 0 {
		if len(exts) < 4 {
			return "", true, nil
		}
		extType := int(exts[0])<<8 | int(exts[1])
		extSize := int(exts[2])<<8 | int(exts[3])
		exts = exts[4:]
		if len(exts) < extSize {
			return "", true, nil
		}
		ext := exts[:extSize]
		exts = exts[extSize:]
		if extType != 0 {
			continue
		}
		return serverNameExtension(ext)
	}
	return "", false, nil
}

func serverNameExtension(ext []byte) (string, bool, error) {
	if len(ext) < 2 {
		return "", true, nil
	}
	listLen := int(ext[0])<<8 | int(ext[1])
	ext = ext[2:]
	if len(ext) < listLen {
		return "", true, nil
	}
	list := ext[:listLen]
	for len(list) > 0 {
		if len(list) < 3 {
			return "", true, nil
		}
		nameType := list[0]
		nameLen := int(list[1])<<8 | int(list[2])
		list = list[3:]
		if len(list) < nameLen {
			return "", true, nil
		}
		name := list[:nameLen]
		list = list[nameLen:]
		if nameType != 0 {
			continue
		}
		host := canonicalHost(string(name))
		if host == "" {
			return "", false, nil
		}
		return host, false, nil
	}
	return "", false, nil
}

func httpRequestHost(data []byte) (string, bool, error) {
	end := headerEnd(data)
	if end < 0 {
		return "", true, nil
	}
	head := data[:end]
	lines := splitLines(head)
	if len(lines) == 0 {
		return "", false, ErrNotSniffable
	}
	parts := strings.Fields(lines[0])
	if len(parts) != 3 || !strings.HasPrefix(parts[2], "HTTP/1.") {
		return "", false, ErrNotSniffable
	}
	if parts[0] == "CONNECT" {
		return canonicalHost(parts[1]), false, nil
	}
	for _, line := range lines[1:] {
		colon := strings.IndexByte(line, ':')
		if colon <= 0 {
			continue
		}
		if !strings.EqualFold(strings.TrimSpace(line[:colon]), "host") {
			continue
		}
		return canonicalHost(line[colon+1:]), false, nil
	}
	return "", false, nil
}

func headerEnd(data []byte) int {
	if i := bytes.Index(data, []byte("\r\n\r\n")); i >= 0 {
		return i
	}
	if i := bytes.Index(data, []byte("\n\n")); i >= 0 {
		return i
	}
	return -1
}

func splitLines(head []byte) []string {
	text := strings.ReplaceAll(string(head), "\r\n", "\n")
	return strings.Split(text, "\n")
}

func canonicalHost(raw string) string {
	host := strings.TrimSpace(raw)
	if host == "" {
		return ""
	}

	if strings.HasPrefix(host, "[") {
		if end := strings.IndexByte(host, ']'); end > 0 {
			host = host[1:end]
		}
	} else if colon := strings.LastIndexByte(host, ':'); colon > 0 && strings.Count(host, ":") == 1 {
		host = host[:colon]
	}
	host = strings.TrimSuffix(host, ".")
	if host == "" {
		return ""
	}
	for i := 0; i < len(host); i++ {
		if host[i] >= 0x80 {
			return ""
		}
	}
	return strings.ToLower(host)
}
