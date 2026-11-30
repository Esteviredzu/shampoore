package panel

import (
	"net/http"
	"testing"
)

func TestLoginCookieIsSecureBehindTLSProxy(t *testing.T) {
	api, _, _ := newTestAPI(t, "secret")
	h := api.Handler()

	rec := perform(h, http.MethodPost, "/api/login", `{"token":"secret"}`, func(r *http.Request) {
		r.Header.Set("X-Forwarded-Proto", "https")
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("login = %d: %s", rec.Code, rec.Body.String())
	}
	cookies := rec.Result().Cookies()
	if len(cookies) != 1 || !cookies[0].Secure {
		t.Fatalf("cookie is not Secure behind TLS proxy: %+v", cookies)
	}

	rec = perform(h, http.MethodPost, "/api/login", `{"token":"secret"}`, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("plain login = %d: %s", rec.Code, rec.Body.String())
	}
	if cookies := rec.Result().Cookies(); len(cookies) != 1 || cookies[0].Secure {
		t.Fatalf("plain HTTP login unexpectedly got Secure cookie: %+v", cookies)
	}
}

func TestCrossOriginUnsafeRequestsAreRejected(t *testing.T) {
	api, _, _ := newTestAPI(t, "secret")
	h := api.Handler()

	rec := perform(h, http.MethodPost, "/api/login", `{"token":"secret"}`, func(r *http.Request) {
		r.Header.Set("Origin", "https://evil.example")
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("cross-origin login = %d, want 403 (%s)", rec.Code, rec.Body.String())
	}

	rec = perform(h, http.MethodPost, "/api/login", `{"token":"secret"}`, func(r *http.Request) {
		r.Header.Set("Origin", "http://example.com")
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("same-origin login = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}

	rec = perform(h, http.MethodPost, "/api/login", `{"token":"secret"}`, func(r *http.Request) {
		r.Header.Set("Sec-Fetch-Site", "cross-site")
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("Sec-Fetch-Site cross-site login = %d, want 403", rec.Code)
	}
}
