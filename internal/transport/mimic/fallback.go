package mimic

import (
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

type StubResponse struct {
	ContentType string
	Body        []byte
}

func JSONStub(body string) StubResponse {
	return StubResponse{ContentType: "application/json; charset=utf-8", Body: []byte(body)}
}

func HTMLStub(body string) StubResponse {
	return StubResponse{ContentType: "text/html; charset=utf-8", Body: []byte(body)}
}
