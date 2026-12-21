package mimic

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"

	"github.com/Esteviredzu/shampoore/internal/auth"
)

const (
	DefaultListen = "0.0.0.0:8097"

	modePair   = "pair"
	modeDirect = "direct"
)

type Config struct {
	URL         string `json:"url,omitempty"`
	Secret      string `json:"secret"`
	Namespace   string `json:"namespace,omitempty"`
	UpstreamURL string `json:"upstream_url,omitempty"`
	Listen      string `json:"listen,omitempty"`
	UTLSProfile string `json:"utls_profile,omitempty"`
	Mode        string `json:"mode,omitempty"`
	Role        string `json:"role,omitempty"`

	UserID            string          `json:"user_id,omitempty"`
	Multiuser         bool            `json:"multiuser,omitempty"`
	Users             []auth.UserSpec `json:"users,omitempty"`
	AllowInsecureHTTP bool            `json:"allow_insecure_http,omitempty"`
}

func (c Config) WithDefaults() Config {
	c.URL = strings.TrimSpace(c.URL)
	c.Secret = strings.TrimSpace(c.Secret)
	c.Namespace = strings.TrimSpace(c.Namespace)
	c.UpstreamURL = strings.TrimSpace(c.UpstreamURL)
	c.Listen = strings.TrimSpace(c.Listen)
	c.UTLSProfile = strings.TrimSpace(c.UTLSProfile)
	c.Mode = strings.ToLower(strings.TrimSpace(c.Mode))
	c.Role = strings.ToLower(strings.TrimSpace(c.Role))
	c.UserID = strings.TrimSpace(c.UserID)
	if c.Namespace == "" {
		c.Namespace = "default"
	}
	if c.Mode == "" {
		c.Mode = modePair
	}
	return c
}

func (c Config) Validate() error {
	c = c.WithDefaults()
	if c.Secret == "" {
		return errors.New("secret is required")
	}
	switch c.Mode {
	case modePair, modeDirect:
	default:
		return fmt.Errorf("unsupported mode %q", c.Mode)
	}
	switch c.Role {
	case "", "client", "exit":
	default:
		return fmt.Errorf("unsupported role %q", c.Role)
	}
	if c.UserID != "" {
		if _, err := auth.NormalizeUserID(c.UserID); err != nil {
			return err
		}
	}
	if c.URL != "" {
		if err := ValidateHTTPURL(c.URL, c.AllowInsecureHTTP); err != nil {
			return err
		}
	}
	if c.UpstreamURL != "" {
		if err := ValidateHTTPURL(c.UpstreamURL, true); err != nil {
			return fmt.Errorf("upstream_url: %w", err)
		}
	}
	if c.Listen != "" {
		if _, _, err := net.SplitHostPort(c.Listen); err != nil {
			return fmt.Errorf("listen: %w", err)
		}
	}
	return nil
}

func (c Config) ValidateForRole(role string) error {
	if err := c.Validate(); err != nil {
		return err
	}
	if role == "server" && c.Mode == modeDirect {
		return nil
	}
	if strings.TrimSpace(c.URL) == "" {
		return errors.New("url is required")
	}
	if role == "server" && c.Role != "" && c.Role != "exit" {
		return fmt.Errorf("server role must be exit, got %q", c.Role)
	}
	return nil
}

func ValidateHTTPURL(raw string, allowInsecure bool) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("invalid url %q: %w", raw, err)
	}
	if u.Host == "" {
		return fmt.Errorf("invalid url %q: host is required", raw)
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		return nil
	case "http":
		if !allowInsecure {
			return fmt.Errorf("insecure http:// is disabled for %q", raw)
		}
		return nil
	default:
		return fmt.Errorf("unsupported url scheme %q", u.Scheme)
	}
}

func (c Config) IsPairMode() bool {
	return c.WithDefaults().Mode == modePair
}

func DecodeQuery(q url.Values) (Config, error) {
	cfg := Config{
		URL:         strings.TrimSpace(q.Get("url")),
		Secret:      strings.TrimSpace(q.Get("secret")),
		Namespace:   strings.TrimSpace(q.Get("ns")),
		UTLSProfile: strings.TrimSpace(q.Get("utls_profile")),
		UserID:      strings.TrimSpace(q.Get("user_id")),
	}
	cfg.Multiuser, _ = strconv.ParseBool(q.Get("multiuser"))
	cfg.AllowInsecureHTTP, _ = strconv.ParseBool(q.Get("allow_insecure_http"))
	return cfg, nil
}

func EncodeQuery(cfg Config, q url.Values) {
	cfg = cfg.WithDefaults()
	if cfg.URL != "" {
		q.Set("url", cfg.URL)
	}
	if cfg.Secret != "" {
		q.Set("secret", cfg.Secret)
	}
	if cfg.Namespace != "" && cfg.Namespace != "default" {
		q.Set("ns", cfg.Namespace)
	}
	if cfg.UTLSProfile != "" {
		q.Set("utls_profile", cfg.UTLSProfile)
	}
	if cfg.UserID != "" {
		q.Set("user_id", cfg.UserID)
	}
	if cfg.Multiuser {
		q.Set("multiuser", "1")
	}
	if cfg.AllowInsecureHTTP {
		q.Set("allow_insecure_http", "1")
	}
}

const (
	PairMode   = modePair
	DirectMode = modeDirect
)
