package shrules

import (
	"fmt"
	"net/netip"
	"strings"
)

type Rule struct {
	Action Action

	Selector Selector

	Ref Ref

	Line int

	Text string
}

func (r Rule) HasRef() bool {
	return r.Ref.Tag != ""
}

func (r Rule) RefKind() RefKind { return r.Ref.Kind }

func (r Rule) String() string {
	body := r.Text
	if r.HasRef() {
		body = r.Ref.Text()
	} else {
		body = r.Selector.Text()
	}
	return string(r.Action) + " " + body
}

type ParseError struct {
	Line int
	Msg  string
}

func (e *ParseError) Error() string {
	if e.Line > 0 {
		return fmt.Sprintf("line %d: %s", e.Line, e.Msg)
	}
	return e.Msg
}

func parseErrorf(line int, format string, args ...any) error {
	return &ParseError{Line: line, Msg: fmt.Sprintf(format, args...)}
}

func Parse(text string) ([]Rule, error) {
	lines := strings.Split(text, "\n")
	rules := make([]Rule, 0, len(lines))
	for i, raw := range lines {
		lineNo := i + 1
		line := stripComment(raw)
		if line == "" {
			continue
		}
		rule, err := parseLine(line, lineNo)
		if err != nil {
			return nil, err
		}
		rules = append(rules, rule)
	}
	return rules, nil
}

func stripComment(line string) string {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(trimmed, "#") || strings.HasPrefix(trimmed, "//") || strings.HasPrefix(trimmed, ";") {
		return ""
	}
	if i := strings.IndexByte(trimmed, '#'); i >= 0 {
		trimmed = strings.TrimSpace(trimmed[:i])
	}
	return trimmed
}

func parseLine(line string, lineNo int) (Rule, error) {
	rule := Rule{Line: lineNo}
	action, rest := splitActionPrefix(line)
	rule.Action = action
	rule.Text = rest
	if rest == "" {
		return Rule{}, parseErrorf(lineNo, "rule has an action but no selector")
	}
	body := rest

	lower := strings.ToLower(body)
	switch {
	case strings.HasPrefix(lower, "geosite:"):
		tag, err := normalizeTag(body[len("geosite:"):])
		if err != nil {
			return Rule{}, parseErrorf(lineNo, "geosite: %v", err)
		}
		rule.Ref = Ref{Kind: RefSite, Tag: tag}
		rule.Text = "geosite:" + tag
		return rule, nil
	case strings.HasPrefix(lower, "geoip:"):
		tag, err := normalizeTag(body[len("geoip:"):])
		if err != nil {
			return Rule{}, parseErrorf(lineNo, "geoip: %v", err)
		}
		rule.Ref = Ref{Kind: RefIP, Tag: tag}
		rule.Text = "geoip:" + tag
		return rule, nil
	case strings.HasPrefix(lower, "domain:"):
		sel, err := parseDomainSelector(KindDomain, body[len("domain:"):])
		if err != nil {
			return Rule{}, parseErrorf(lineNo, "%v", err)
		}
		rule.Selector = sel
		return rule, nil
	case strings.HasPrefix(lower, "full:"):
		sel, err := parseDomainSelector(KindFull, body[len("full:"):])
		if err != nil {
			return Rule{}, parseErrorf(lineNo, "%v", err)
		}
		rule.Selector = sel
		return rule, nil
	case strings.HasPrefix(lower, "keyword:"):
		value := strings.ToLower(strings.TrimSpace(body[len("keyword:"):]))
		if value == "" {
			return Rule{}, parseErrorf(lineNo, "keyword selector is empty")
		}
		if len(value) > maxSelectorValue {
			return Rule{}, parseErrorf(lineNo, "keyword selector is too long")
		}
		rule.Selector = Selector{Kind: KindKeyword, Value: value}
		return rule, nil
	case strings.HasPrefix(lower, "regexp:"):
		value := strings.TrimSpace(body[len("regexp:"):])
		if value == "" {
			return Rule{}, parseErrorf(lineNo, "regexp selector is empty")
		}
		if len(value) > maxSelectorValue {
			return Rule{}, parseErrorf(lineNo, "regexp selector is too long")
		}
		sel := Selector{Kind: KindRegexp, Value: value}
		if _, err := sel.Regexp(); err != nil {
			return Rule{}, parseErrorf(lineNo, "%v", err)
		}
		rule.Selector = sel
		return rule, nil
	}

	if strings.Contains(body, "@") {
		return Rule{}, parseErrorf(lineNo,
			"domain attributes (%q) are not supported in this version; drop the @attribute suffix", body)
	}

	if isIPLike(body) {
		cidr, err := normalizeIP(body)
		if err != nil {
			return Rule{}, parseErrorf(lineNo, "%v", err)
		}
		rule.Selector = Selector{Kind: KindIP, Value: cidr}
		return rule, nil
	}

	if strings.ContainsAny(body, " \t") {
		return Rule{}, parseErrorf(lineNo,
			"%q contains whitespace; put exactly one selector per line", body)
	}
	domain, err := normalizeDomain(body)
	if err != nil {
		return Rule{}, parseErrorf(lineNo, "%v", err)
	}
	rule.Selector = Selector{Kind: KindDomain, Value: domain}
	return rule, nil
}

func splitActionPrefix(line string) (Action, string) {
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return "", ""
	}
	if action, ok := ParseAction(fields[0]); ok {
		return action, strings.TrimSpace(line[len(fields[0]):])
	}
	return "", strings.TrimSpace(line)
}

func parseDomainSelector(kind Kind, raw string) (Selector, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return Selector{}, fmt.Errorf("%s selector is empty", kind)
	}
	if strings.ContainsAny(value, " \t") {
		return Selector{}, fmt.Errorf("%s %q contains whitespace", kind, raw)
	}
	if strings.Contains(value, "@") {
		return Selector{}, fmt.Errorf("domain attributes (%q) are not supported in this version", raw)
	}
	domain, err := normalizeDomain(value)
	if err != nil {
		return Selector{}, err
	}
	return Selector{Kind: kind, Value: domain}, nil
}

func normalizeTag(raw string) (string, error) {
	tag := strings.TrimSpace(raw)
	if tag == "" {
		return "", fmt.Errorf("category tag is empty")
	}
	if strings.ContainsAny(tag, " \t/@:") {
		return "", fmt.Errorf("category tag %q contains a disallowed character", raw)
	}
	return tag, nil
}

func isIPLike(raw string) bool {
	if strings.Contains(raw, "/") {
		_, err := netip.ParsePrefix(raw)
		return err == nil
	}
	_, err := netip.ParseAddr(raw)
	return err == nil
}

func normalizeIP(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if strings.Contains(raw, "/") {
		prefix, err := netip.ParsePrefix(raw)
		if err != nil {
			return "", fmt.Errorf("%q is not a valid CIDR: %w", raw, err)
		}
		prefix = prefix.Masked()
		if prefix.Addr().Is4In6() {
			prefix = netip.PrefixFrom(prefix.Addr().Unmap(), prefix.Bits()-96)
		}
		return prefix.String(), nil
	}
	addr, err := netip.ParseAddr(raw)
	if err != nil {
		return "", fmt.Errorf("%q is not a valid IP address: %w", raw, err)
	}
	addr = addr.Unmap()
	bits := 128
	if addr.Is4() {
		bits = 32
	}
	return netip.PrefixFrom(addr, bits).String(), nil
}

func ParseIPSelector(sel Selector) (netip.Prefix, error) {
	if sel.Kind != KindIP {
		return netip.Prefix{}, fmt.Errorf("selector %q is not an IP", sel.Text())
	}
	return netip.ParsePrefix(sel.Value)
}
