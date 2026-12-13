package shrules

import (
	"fmt"
	"net/netip"
	"regexp"
	"strings"
)

type Profile struct {
	name   string
	rules  []Rule
	action Action

	byDomain *suffixIndex
	exact    map[string]candidate
	keywords []keywordEntry
	regexps  []regexpEntry
	ips      ipMatcher
	active   bool

	domainRuleCount int
}

type keywordEntry struct {
	value  string
	action Action
	order  int32
}

type regexpEntry struct {
	re     *regexp.Regexp
	action Action
	order  int32
}

func NewProfile(name string, rules []Rule, defaultAction Action, refExpand func(Ref) ([]Selector, error)) (*Profile, error) {
	if defaultAction == "" {
		defaultAction = ActionProxy
	}
	if !defaultAction.Valid() {
		return nil, fmt.Errorf("profile %q: unknown default action %q", name, defaultAction)
	}
	p := &Profile{
		name:     name,
		action:   defaultAction,
		byDomain: newSuffixIndex(len(rules)),
		exact:    make(map[string]candidate),
	}

	expanded := make([]Rule, 0, len(rules))
	for _, rule := range rules {
		if !rule.HasRef() {
			expanded = append(expanded, rule)
			continue
		}
		if refExpand == nil {
			return nil, fmt.Errorf("profile %q: %s requires a compiled catalog", name, rule.Ref.Text())
		}
		selectors, err := refExpand(rule.Ref)
		if err != nil {
			return nil, fmt.Errorf("profile %q line %d: %w", name, rule.Line, err)
		}
		if len(selectors) == 0 {
			return nil, fmt.Errorf("profile %q line %d: %s resolved to nothing",
				name, rule.Line, rule.Ref.Text())
		}
		for _, sel := range selectors {
			expanded = append(expanded, Rule{Action: rule.Action, Selector: sel, Line: rule.Line})
		}
	}

	for order, rule := range expanded {
		action := rule.Action
		if action == "" {
			action = defaultAction
		}
		if !action.Valid() {
			return nil, fmt.Errorf("profile %q line %d: unknown action %q", name, rule.Line, action)
		}
		idx := int32(order)
		cand := candidate{action: action, order: idx}
		sel := rule.Selector
		switch sel.Kind {
		case KindDomain:
			p.byDomain.insert(sel.Value, action, idx)
			p.domainRuleCount++
		case KindFull:
			p.insertExact(sel.Value, cand)
			p.domainRuleCount++
		case KindKeyword:
			p.keywords = append(p.keywords, keywordEntry{value: sel.Value, action: action, order: idx})
			p.domainRuleCount++
		case KindRegexp:
			re, err := sel.Regexp()
			if err != nil {
				return nil, fmt.Errorf("profile %q line %d: %w", name, rule.Line, err)
			}
			p.regexps = append(p.regexps, regexpEntry{re: re, action: action, order: idx})
			p.domainRuleCount++
		case KindIP:
			prefix, err := ParseIPSelector(sel)
			if err != nil {
				return nil, fmt.Errorf("profile %q line %d: %w", name, rule.Line, err)
			}
			p.ips.insert(prefix, cand)
		default:
			return nil, fmt.Errorf("profile %q line %d: unknown selector kind %d", name, rule.Line, sel.Kind)
		}
		p.active = true
	}
	p.rules = expanded
	return p, nil
}

func (p *Profile) Name() string { return p.name }

func (p *Profile) Named(name string) *Profile {
	if p == nil {
		return nil
	}
	clone := *p
	clone.name = name
	return &clone
}

func (p *Profile) DefaultAction() Action { return p.action }

func (p *Profile) Active() bool { return p != nil && p.active }

func (p *Profile) HasDomainRules() bool {
	if p == nil {
		return false
	}
	return p.domainRuleCount > 0
}

func (p *Profile) Rules() []Rule {
	if p == nil {
		return nil
	}
	out := make([]Rule, len(p.rules))
	copy(out, p.rules)
	return out
}

func (p *Profile) Decide(host string, addr netip.Addr) (Action, bool) {
	if p == nil || !p.active {
		return "", false
	}
	best := candidate{}
	found := false
	consider := func(c candidate) {
		if !found || c.order < best.order {
			best, found = c, true
		}
	}

	if host != "" {
		if h, ok := normalizeMatchHost(host); ok {
			if c, ok := p.byDomain.match(h); ok {
				consider(c)
			}
			if c, ok := p.exact[h]; ok {
				consider(c)
			}
			for _, kw := range p.keywords {
				if strings.Contains(h, kw.value) {
					consider(candidate{action: kw.action, order: kw.order})
				}
			}
			for _, rx := range p.regexps {
				if rx.re.MatchString(h) {
					consider(candidate{action: rx.action, order: rx.order})
				}
			}
		}
	}

	if addr.IsValid() {
		if c, ok := p.ips.lookup(addr); ok {
			consider(c)
		}
	}

	if !found {
		return "", false
	}
	return best.action, true
}

func (p *Profile) ActionFor(host string, addr netip.Addr) Action {
	if action, ok := p.Decide(host, addr); ok {
		return action
	}
	if p == nil {
		return ActionProxy
	}
	return p.action
}

func normalizeMatchHost(host string) (string, bool) {
	h := normalizeHost(host)
	if h == "" {
		return "", false
	}
	return h, true
}

func (p *Profile) insertExact(domain string, cand candidate) {
	if cur, ok := p.exact[domain]; ok && cur.order <= cand.order {
		return
	}
	p.exact[domain] = cand
}

func (p *Profile) String() string {
	if p == nil {
		return "<nil profile>"
	}
	return fmt.Sprintf("profile %s: %d rules, default %s", p.name, len(p.rules), p.action)
}
