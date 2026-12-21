package stealth

import (
	"bytes"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
)

const rewriteMaxBlock = 64 << 10

type browserUpgradeConn struct {
	net.Conn

	session *Session

	mu      sync.Mutex
	buffer  []byte
	written bool
}

func NewBrowserConn(conn net.Conn, session *Session) net.Conn {
	if conn == nil {
		return nil
	}
	if session == nil {
		session = NewSession(SessionConfig{})
	}
	return &browserUpgradeConn{Conn: conn, session: session}
}

func (c *browserUpgradeConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.written {
		return c.Conn.Write(p)
	}
	c.buffer = append(c.buffer, p...)

	if len(c.buffer) > rewriteMaxBlock {
		return c.flush(p)
	}
	end := bytes.Index(c.buffer, []byte("\r\n\r\n"))
	if end < 0 {

		if !looksLikeHTTPRequest(c.buffer) {
			return c.flush(p)
		}
		return len(p), nil
	}
	end += 4

	rewritten, err := c.rewrite(c.buffer[:end])
	if err == nil {
		err = writeAll(c.Conn, rewritten)
	}
	if err == nil && end < len(c.buffer) {
		err = writeAll(c.Conn, c.buffer[end:])
	}
	c.buffer = nil
	c.written = true
	if err != nil {
		return 0, err
	}
	return len(p), nil
}

func (c *browserUpgradeConn) flush(p []byte) (int, error) {
	buf := c.buffer
	c.buffer = nil
	c.written = true
	if err := writeAll(c.Conn, buf); err != nil {
		return 0, err
	}
	return len(p), nil
}

func looksLikeHTTPRequest(prefix []byte) bool {
	if len(prefix) == 0 {
		return true
	}
	const method = "GET "
	if len(prefix) <= len(method) {
		return strings.HasPrefix(method, string(prefix))
	}
	return strings.HasPrefix(string(prefix), method)
}

func (c *browserUpgradeConn) rewrite(block []byte) ([]byte, error) {
	lines := strings.Split(string(block), "\r\n")
	if len(lines) < 3 || !strings.Contains(lines[0], " HTTP/1.") {
		return block, nil
	}

	existing := make(map[string]bool, len(lines))
	host := ""
	for _, line := range lines[1:] {
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(name))
		existing[key] = true
		if key == "host" {
			host = strings.TrimSpace(value)
		}
	}

	injected := c.session.UpgradeHeaders(host)

	var out bytes.Buffer
	out.WriteString(lines[0])
	out.WriteString("\r\n")
	for _, line := range lines[1:] {
		name, _, ok := strings.Cut(line, ":")
		if !ok {
			out.WriteString(line)
			out.WriteString("\r\n")
			continue
		}
		key := strings.ToLower(strings.TrimSpace(name))
		if _, replaced := injected[key]; key == "" || replaced {

			continue
		}
		out.WriteString(line)
		out.WriteString("\r\n")
	}
	for _, name := range browserHeaderOrder {
		key := strings.ToLower(name)
		for _, value := range injected[key] {
			fmt.Fprintf(&out, "%s: %s\r\n", name, value)
		}
	}

	extra := make([]string, 0, len(injected))
	for key := range injected {
		if _, ordered := browserHeaderIndex[key]; ordered {
			continue
		}
		extra = append(extra, key)
	}
	for _, key := range extra {
		for _, value := range injected[key] {
			fmt.Fprintf(&out, "%s: %s\r\n", http.CanonicalHeaderKey(key), value)
		}
	}
	out.WriteString("\r\n")

	ordered, err := reorderHeaderBlock(out.Bytes())
	if err != nil {
		return block, nil
	}
	return ordered, nil
}

func (s *Session) UpgradeHeaders(host string) map[string][]string {
	meta := s.Meta()
	headers := map[string][]string{
		"user-agent":      {meta.UserAgent},
		"accept-language": {s.AcceptLanguage()},
		"accept-encoding": {"gzip, deflate, br, zstd"},
		"accept":          {"*/*"},
		"sec-fetch-site":  {"same-origin"},
		"sec-fetch-mode":  {"websocket"},
		"sec-fetch-dest":  {"websocket"},
		"cache-control":   {"no-cache"},
		"pragma":          {"no-cache"},
	}
	if meta.SecCHUA != "" {
		headers["sec-ch-ua"] = []string{meta.SecCHUA}
		headers["sec-ch-ua-mobile"] = []string{meta.SecCHUAMobile}
		headers["sec-ch-ua-platform"] = []string{meta.SecCHUAPlatform}
	}
	if host = strings.TrimSpace(host); host != "" {
		origin := "https://" + host
		headers["origin"] = []string{origin}
		headers["referer"] = []string{origin + "/"}
	}
	return headers
}

var browserHeaderIndex = func() map[string]struct{} {
	out := make(map[string]struct{}, len(browserHeaderOrder))
	for _, name := range browserHeaderOrder {
		out[strings.ToLower(name)] = struct{}{}
	}
	return out
}()
