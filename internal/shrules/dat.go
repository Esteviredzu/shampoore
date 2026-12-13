package shrules

import (
	"errors"
	"fmt"
	"io"
	"math"
	"net/netip"
	"os"
	"strings"

	"google.golang.org/protobuf/encoding/protowire"
)

const (
	fieldSiteCountry = 1
	fieldSiteDomain  = 2

	fieldDomainType  = 1
	fieldDomainValue = 2
	fieldDomainAttrs = 3

	fieldIPCountry = 1
	fieldIPCIDR    = 2
	fieldIPReverse = 3

	fieldCIDRIP     = 1
	fieldCIDRPrefix = 2
)

type domainType uint64

const (
	domainTypePlain  domainType = 0
	domainTypeRegexp domainType = 1
	domainTypeDomain domainType = 2
	domainTypeFull   domainType = 3
)

type Catalog struct {
	kind RefKind

	entries map[string][]Selector

	attributed map[string]int

	size int64
}

func (c *Catalog) Entries() int {
	if c == nil {
		return 0
	}
	return len(c.entries)
}

func (c *Catalog) Tags() []string {
	if c == nil {
		return nil
	}
	out := make([]string, 0, len(c.entries))
	for tag := range c.entries {
		out = append(out, tag)
	}
	sortStrings(out)
	return out
}

func (c *Catalog) Has(tag string) bool {
	if c == nil {
		return false
	}
	_, ok := c.entries[normalizeTagKey(tag)]
	return ok
}

func (c *Catalog) Selectors(tag string) []Selector {
	if c == nil {
		return nil
	}
	return c.entries[normalizeTagKey(tag)]
}

func normalizeTagKey(tag string) string {
	return strings.ToUpper(strings.TrimSpace(tag))
}

func LoadCatalogFile(path string) (*Catalog, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	kind := RefSite
	lower := strings.ToLower(path)
	if strings.Contains(lower, "geoip") {
		kind = RefIP
	}
	catalog, err := ParseCatalog(f, kind)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	catalog.size = info.Size()
	return catalog, nil
}

func ParseCatalog(r io.Reader, kind RefKind) (*Catalog, error) {
	return ParseCatalogFiltered(r, kind, nil)
}

func ParseCatalogFiltered(r io.Reader, kind RefKind, keep func(string) bool) (*Catalog, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	catalog := &Catalog{
		kind:       kind,
		entries:    make(map[string][]Selector),
		attributed: make(map[string]int),
		size:       int64(len(data)),
	}
	if len(data) == 0 {
		return catalog, nil
	}

	rest := data
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		rest = rest[n:]
		if typ != protowire.BytesType {
			m := protowire.ConsumeFieldValue(num, typ, rest)
			if m < 0 {
				return nil, protowire.ParseError(m)
			}
			rest = rest[m:]
			continue
		}
		body, m := protowire.ConsumeBytes(rest)
		if m < 0 {
			return nil, protowire.ParseError(m)
		}
		rest = rest[m:]
		if num != fieldSiteCountry && num != fieldIPCountry {
			continue
		}
		entry, err := parseCatalogEntry(body, kind, keep)
		if err != nil {
			return nil, err
		}
		if entry.tag == "" || (keep != nil && !keep(entry.tag)) {
			continue
		}
		if entry.attributed > 0 {
			catalog.attributed[entry.tag] += entry.attributed
		}
		if existing, ok := catalog.entries[entry.tag]; ok {
			catalog.entries[entry.tag] = append(existing, entry.selectors...)
			continue
		}
		catalog.entries[entry.tag] = entry.selectors
	}
	return catalog, nil
}

type catalogEntry struct {
	tag        string
	selectors  []Selector
	attributed int
}

func parseCatalogEntry(body []byte, kind RefKind, keep func(string) bool) (catalogEntry, error) {
	var (
		tag        string
		selectors  []Selector
		attributed int
	)
	rest := body
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return catalogEntry{}, protowire.ParseError(n)
		}
		rest = rest[n:]

		switch {
		case num == fieldSiteCountry && typ == protowire.BytesType:
			value, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return catalogEntry{}, protowire.ParseError(m)
			}
			rest = rest[m:]
			tag = normalizeTagKey(string(value))

		case kind == RefSite && num == fieldSiteDomain && typ == protowire.BytesType:
			value, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return catalogEntry{}, protowire.ParseError(m)
			}
			rest = rest[m:]
			if tag != "" && keep != nil && !keep(tag) {
				continue
			}
			sel, hasAttrs, err := parseDomainEntry(value)
			if err != nil {
				return catalogEntry{}, err
			}
			if hasAttrs {
				attributed++
				continue
			}
			if sel.Value != "" {
				selectors = append(selectors, sel)
			}

		case kind == RefIP && num == fieldIPCIDR && typ == protowire.BytesType:
			value, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return catalogEntry{}, protowire.ParseError(m)
			}
			rest = rest[m:]
			if tag != "" && keep != nil && !keep(tag) {
				continue
			}
			sel, err := parseCIDREntry(value)
			if err != nil {
				return catalogEntry{}, err
			}
			selectors = append(selectors, sel)

		default:
			m := protowire.ConsumeFieldValue(num, typ, rest)
			if m < 0 {
				return catalogEntry{}, protowire.ParseError(m)
			}
			rest = rest[m:]
		}
	}
	return catalogEntry{tag: tag, selectors: selectors, attributed: attributed}, nil
}

func parseDomainEntry(body []byte) (sel Selector, hasAttrs bool, err error) {
	var (
		domainKind domainType
		value      string
		attrs      bool
	)
	rest := body
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return Selector{}, false, protowire.ParseError(n)
		}
		rest = rest[n:]
		switch {
		case num == fieldDomainType && typ == protowire.VarintType:
			v, m := protowire.ConsumeVarint(rest)
			if m < 0 {
				return Selector{}, false, protowire.ParseError(m)
			}
			rest = rest[m:]
			domainKind = domainType(v)
		case num == fieldDomainValue && typ == protowire.BytesType:
			v, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return Selector{}, false, protowire.ParseError(m)
			}
			rest = rest[m:]
			value = string(v)
		case num == fieldDomainAttrs && typ == protowire.BytesType:
			v, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return Selector{}, false, protowire.ParseError(m)
			}
			rest = rest[m:]
			if len(v) > 0 {
				attrs = true
			}
		default:
			m := protowire.ConsumeFieldValue(num, typ, rest)
			if m < 0 {
				return Selector{}, false, protowire.ParseError(m)
			}
			rest = rest[m:]
		}
	}
	if value == "" {
		return Selector{}, false, nil
	}
	if attrs {
		return Selector{}, true, nil
	}
	switch domainKind {
	case domainTypeRegexp:
		sel := Selector{Kind: KindRegexp, Value: value}
		if _, err := sel.Regexp(); err != nil {
			return Selector{}, false, fmt.Errorf("catalog regexp %q: %w", value, err)
		}
		return sel, false, nil
	case domainTypeDomain:
		domain, err := normalizeDomain(value)
		if err != nil {
			return Selector{}, false, err
		}
		return Selector{Kind: KindDomain, Value: domain}, false, nil
	case domainTypeFull:
		domain, err := normalizeDomain(value)
		if err != nil {
			return Selector{}, false, err
		}
		return Selector{Kind: KindFull, Value: domain}, false, nil
	case domainTypePlain:
		domain, err := normalizeDomain(value)
		if err != nil {
			return Selector{}, false, err
		}
		return Selector{Kind: KindDomain, Value: domain}, false, nil
	}
	return Selector{}, false, nil
}

func (c *Catalog) Attributed(tag string) int {
	if c == nil {
		return 0
	}
	return c.attributed[normalizeTagKey(tag)]
}

func parseCIDREntry(body []byte) (Selector, error) {
	var (
		ipBytes []byte
		bits    uint64
		haveIP  bool
	)
	rest := body
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return Selector{}, protowire.ParseError(n)
		}
		rest = rest[n:]
		switch {
		case num == fieldCIDRIP && typ == protowire.BytesType:
			v, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return Selector{}, protowire.ParseError(m)
			}
			rest = rest[m:]
			ipBytes = v
			haveIP = true
		case num == fieldCIDRPrefix && typ == protowire.VarintType:
			v, m := protowire.ConsumeVarint(rest)
			if m < 0 {
				return Selector{}, protowire.ParseError(m)
			}
			rest = rest[m:]
			if v > math.MaxUint8 {
				return Selector{}, fmt.Errorf("CIDR prefix %d is out of range", v)
			}
			bits = v
		default:
			m := protowire.ConsumeFieldValue(num, typ, rest)
			if m < 0 {
				return Selector{}, protowire.ParseError(m)
			}
			rest = rest[m:]
		}
	}
	if !haveIP {
		return Selector{}, errors.New("CIDR entry has no address")
	}
	addr, ok := netip.AddrFromSlice(ipBytes)
	if !ok {
		return Selector{}, fmt.Errorf("CIDR entry has %d address bytes", len(ipBytes))
	}
	addr = addr.Unmap()
	maxBits := 128
	if addr.Is4() {
		maxBits = 32
	}
	if int(bits) > maxBits {
		return Selector{}, fmt.Errorf("CIDR prefix /%d does not fit %s", bits, addr)
	}
	prefix := netip.PrefixFrom(addr, int(bits)).Masked()
	return Selector{Kind: KindIP, Value: prefix.String()}, nil
}

func sortStrings(values []string) {
	if len(values) < 2 {
		return
	}

	for i := 1; i < len(values); i++ {
		for j := i; j > 0 && values[j] < values[j-1]; j-- {
			values[j], values[j-1] = values[j-1], values[j]
		}
	}
}
