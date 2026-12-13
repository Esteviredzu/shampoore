package shrules

import (
	"net/netip"
	"strings"
)

type candidate struct {
	action Action
	order  int32
}

type ipTrie struct {
	nodes []trieNode
}

type trieNode struct {
	child [2]int32
	hit   bool
	value candidate
}

func newIPTrie() *ipTrie {
	return &ipTrie{nodes: []trieNode{{}}}
}

func (t *ipTrie) insert(addr [16]byte, bits int, value candidate) {
	node := int32(0)
	for i := 0; i < bits; i++ {
		bit := (addr[i/8] >> uint(7-i%8)) & 1
		next := t.nodes[node].child[bit]
		if next == 0 {
			t.nodes = append(t.nodes, trieNode{})
			next = int32(len(t.nodes) - 1)
			t.nodes[node].child[bit] = next
		}
		node = next
	}
	cur := &t.nodes[node]
	if !cur.hit || value.order < cur.value.order {
		cur.hit = true
		cur.value = value
	}
}

func (t *ipTrie) lookup(addr [16]byte, bits int) (candidate, bool) {
	node := int32(0)
	best := candidate{}
	found := false
	if cur := &t.nodes[node]; cur.hit {
		best, found = cur.value, true
	}
	for i := 0; i < bits; i++ {
		bit := (addr[i/8] >> uint(7-i%8)) & 1
		next := t.nodes[node].child[bit]
		if next == 0 {
			break
		}
		node = next
		if cur := &t.nodes[node]; cur.hit {
			if !found || cur.value.order < best.order {
				best, found = cur.value, true
			}
		}
	}
	return best, found
}

func addrBytes(a netip.Addr) [16]byte {
	var out [16]byte
	if a.Is4() {
		b := a.As4()
		copy(out[12:], b[:])
		return out
	}
	b := a.As16()
	copy(out[:], b[:])
	return out
}

type ipMatcher struct {
	v4 *ipTrie
	v6 *ipTrie
}

func (m *ipMatcher) insert(prefix netip.Prefix, value candidate) {
	prefix = prefix.Masked()
	addr := prefix.Addr()
	bits := prefix.Bits()
	if addr.Is4In6() {
		addr = addr.Unmap()
		bits -= 96
	}
	if addr.Is4() {
		if m.v4 == nil {
			m.v4 = newIPTrie()
		}

		var packed [16]byte
		copy(packed[:4], addr.AsSlice())
		m.v4.insert(packed, bits, value)
		return
	}
	if m.v6 == nil {
		m.v6 = newIPTrie()
	}
	m.v6.insert(addrBytes(addr), bits, value)
}

func (m *ipMatcher) lookup(addr netip.Addr) (candidate, bool) {
	if !addr.IsValid() {
		return candidate{}, false
	}
	if addr.Is4In6() {
		addr = addr.Unmap()
	}
	if addr.Is4() {
		if m.v4 == nil {
			return candidate{}, false
		}
		var packed [16]byte
		copy(packed[:4], addr.AsSlice())
		return m.v4.lookup(packed, 32)
	}
	if m.v6 == nil {
		return candidate{}, false
	}
	return m.v6.lookup(addrBytes(addr), 128)
}

type suffixIndex struct {
	entries map[string]candidate
}

func newSuffixIndex(size int) *suffixIndex {
	return &suffixIndex{entries: make(map[string]candidate, size)}
}

func (s *suffixIndex) insert(domain string, action Action, order int32) {
	if cur, ok := s.entries[domain]; ok && cur.order <= order {
		return
	}
	s.entries[domain] = candidate{action: action, order: order}
}

func (s *suffixIndex) match(host string) (candidate, bool) {
	if s == nil || len(s.entries) == 0 {
		return candidate{}, false
	}
	best := candidate{}
	found := false
	for rest := host; ; {
		if cur, ok := s.entries[rest]; ok {
			if !found || cur.order < best.order {
				best, found = cur, true
			}
		}
		dot := strings.IndexByte(rest, '.')
		if dot < 0 {
			break
		}
		rest = rest[dot+1:]
	}
	return best, found
}
