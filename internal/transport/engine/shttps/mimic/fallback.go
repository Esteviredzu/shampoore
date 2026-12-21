package mimic

import (
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/logging"
	"github.com/Esteviredzu/shampoore/internal/net/stealth"
)

var fallbackGuard = stealth.NewServerGuard(stealth.ServerGuardConfig{
	AllowedMethods: []string{
		http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut,
		http.MethodPatch, http.MethodDelete, http.MethodOptions, http.MethodTrace,
	},
})

func ServeDecoy(w http.ResponseWriter, r *http.Request, status int) {
	fallbackGuard.ServeDecoy(w, r, status)
}

func DecoyHandler(status int) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fallbackGuard.ServeDecoy(w, r, status)
	})
}

var maxDecoyUpstreamBytes int64 = 64 << 10

func ProxyHandler(upstream string, logger logging.ContextLogger, stub http.Handler) http.Handler {
	upstream = strings.TrimSpace(upstream)
	if upstream == "" {
		if stub != nil {
			return stub
		}
		return DecoyHandler(http.StatusNotFound)
	}
	target, err := url.Parse(upstream)
	if err != nil || target.Host == "" {
		return DecoyHandler(http.StatusNotFound)
	}

	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.FlushInterval = -1

	proxy.ModifyResponse = func(resp *http.Response) error {
		if resp == nil || resp.Body == nil {
			return nil
		}
		if maxDecoyUpstreamBytes > 0 {
			resp.Body = &limitedReadCloser{Reader: io.LimitReader(resp.Body, maxDecoyUpstreamBytes), closer: resp.Body}
			resp.ContentLength = -1
			resp.Header.Del("Content-Length")
		}
		return nil
	}
	director := proxy.Director
	proxy.Director = func(r *http.Request) {
		host := r.Host
		proto := strings.TrimSpace(r.Header.Get("X-Forwarded-Proto"))
		director(r)
		r.Host = host
		if proto == "" {
			proto = "http"
			if r.TLS != nil {
				proto = "https"
			}
		}
		r.Header.Set("X-Forwarded-Proto", proto)
		r.Header.Set("X-Forwarded-Host", host)
		if r.Header.Get("X-Forwarded-For") == "" {
			if clientIP, _, splitErr := net.SplitHostPort(r.RemoteAddr); splitErr == nil {
				r.Header.Set("X-Forwarded-For", clientIP)
			}
		}
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		if logger != nil {
			logger.Warn("upstream proxy failed: ", err)
		}
		fallbackGuard.ServeDecoy(w, r, http.StatusNotFound)
	}
	return proxy
}

func StubHandler(paths map[string]StubResponse) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimSuffix(r.URL.Path, "/")
		if path == "" {
			path = "/"
		}
		stub, ok := paths[path]
		if !ok {
			fallbackGuard.ServeDecoy(w, r, http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", stub.ContentType)
		_, _ = w.Write(stub.Body)
	})
}

type PatternStub struct {
	Pattern string
	Method  string
	Stub    StubResponse
}

func PatternStubHandler(exact map[string]StubResponse, patterns []PatternStub) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimSuffix(r.URL.Path, "/")
		if path == "" {
			path = "/"
		}
		if stub, ok := exact[path]; ok {
			writeStub(w, stub)
			return
		}
		for _, pattern := range patterns {
			if method := strings.ToUpper(strings.TrimSpace(pattern.Method)); method != "" && method != r.Method {
				continue
			}
			if matched, err := pathMatch(pattern.Pattern, path); err == nil && matched {
				writeStub(w, pattern.Stub)
				return
			}
		}
		fallbackGuard.ServeDecoy(w, r, http.StatusNotFound)
	})
}

func writeStub(w http.ResponseWriter, stub StubResponse) {
	w.Header().Set("Content-Type", stub.ContentType)
	_, _ = w.Write(stub.Body)
}

func pathMatch(pattern, path string) (bool, error) {
	patternParts := strings.Split(strings.Trim(pattern, "/"), "/")
	pathParts := strings.Split(strings.Trim(path, "/"), "/")
	if len(patternParts) != len(pathParts) {
		return false, nil
	}
	for i := range patternParts {
		switch patternParts[i] {
		case "*":
			if pathParts[i] == "" {
				return false, nil
			}
		default:
			if patternParts[i] != pathParts[i] {
				return false, nil
			}
		}
	}
	return true, nil
}

type StubResponse struct {
	ContentType string
	Body        []byte
}

func JSONStub(body string) StubResponse {
	return StubResponse{ContentType: "application/json; charset=utf-8", Body: []byte(body)}
}

type limitedReadCloser struct {
	io.Reader
	closer io.Closer
}

func (l *limitedReadCloser) Close() error { return l.closer.Close() }

func HTMLStub(body string) StubResponse {
	return StubResponse{ContentType: "text/html; charset=utf-8", Body: []byte(body)}
}
