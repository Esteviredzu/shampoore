package shrules

import (
	"fmt"
	"regexp"
	"strings"

	"golang.org/x/net/idna"
)

type Kind uint8

const (
	KindDomain Kind = iota

	KindFull

	KindKeyword

	KindRegexp

	KindIP
)

func (k Kind) Prefix() string {
	switch k {
	case KindDomain:
		return "domain:"
	case KindFull:
		return "full:"
	case KindKeyword:
		return "keyword:"
	case KindRegexp:
		return "regexp:"
	}
	return ""
}

func (k Kind) valid() bool {
	switch k {
	case KindDomain, KindFull, KindKeyword, KindRegexp, KindIP:
		return true
	}
	return false
}

func (k Kind) String() string {
	switch k {
	case KindDomain:
		return "domain"
	case KindFull:
		return "full"
	case KindKeyword:
		return "keyword"
	case KindRegexp:
		return "regexp"
	case KindIP:
		return "ip"
	}
	return "unknown"
}

type Selector struct {
	Kind  Kind
	Value string
}

func (s Selector) Text() string {
	return s.Kind.Prefix() + s.Value
}

type RefKind uint8

const (
	RefSite RefKind = iota

	RefIP
)

type Ref struct {
	Kind RefKind
	Tag  string
}

func (r Ref) Text() string {
	if r.Kind == RefIP {
		return "geoip:" + r.Tag
	}
	return "geosite:" + r.Tag
}

const (
	maxSelectorValue = 4096
	maxDomainValue   = 253
)

func normalizeDomain(raw string) (string, error) {
	v := strings.TrimSpace(raw)
	v = strings.TrimPrefix(v, "*")
	v = strings.TrimLeft(v, ".")
	if v == "" {
		return "", fmt.Errorf("domain selector is empty")
	}
	if strings.ContainsAny(v, " \t/@") {
		return "", fmt.Errorf("domain %q contains a disallowed character", raw)
	}
	v = strings.ToLower(v)
	if strings.HasSuffix(v, ".") {
		v = strings.TrimSuffix(v, ".")
	}
	if v == "" {
		return "", fmt.Errorf("domain selector is empty")
	}
	if !isASCII(v) {
		ascii, err := idna.ToASCII(v)
		if err != nil {
			return "", fmt.Errorf("domain %q is not a valid IDN: %w", raw, err)
		}
		v = strings.ToLower(ascii)
	}
	if len(v) > maxDomainValue {
		return "", fmt.Errorf("domain %q is too long", raw)
	}
	if strings.HasPrefix(v, ".") || strings.Contains(v, "..") {
		return "", fmt.Errorf("domain %q has empty labels", raw)
	}
	return v, nil
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func normalizeHost(raw string) string {
	h := strings.TrimSpace(raw)
	if h == "" {
		return ""
	}
	h = strings.TrimSuffix(h, ".")
	if h == "" {
		return ""
	}
	if !isASCII(h) {
		if ascii, err := idna.ToASCII(h); err == nil {
			h = ascii
		}
	}
	return strings.ToLower(h)
}

func (s Selector) Regexp() (*regexp.Regexp, error) {
	if s.Kind != KindRegexp {
		return nil, fmt.Errorf("selector %q is not a regexp", s.Text())
	}
	re, err := regexp.Compile(s.Value)
	if err != nil {
		return nil, fmt.Errorf("regexp %q: %w", s.Value, err)
	}
	return re, nil
}
