package shrules

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/klauspost/compress/zstd"
)

const (
	artifactMagic   = "SHRL"
	artifactVersion = 1

	artifactFlagZstd = 1 << 0
)

var (
	ErrBadArtifact = errors.New("shrules: malformed artifact")

	ErrArtifactVersion = errors.New("shrules: unsupported artifact version")
)

type Artifact struct {
	DefaultAction Action

	Rules []Rule
}

func WriteArtifact(w io.Writer, defaultAction Action, rules []Rule) error {
	if !defaultAction.Valid() {
		return fmt.Errorf("shrules: invalid default action %q", defaultAction)
	}
	body, err := encodeArtifactBody(defaultAction, rules)
	if err != nil {
		return err
	}

	var header [8]byte
	copy(header[:4], artifactMagic)
	binary.BigEndian.PutUint16(header[4:6], artifactVersion)
	binary.BigEndian.PutUint16(header[6:8], artifactFlagZstd)

	compressed, err := compressPayload(body)
	if err != nil {
		return err
	}
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	_, err = w.Write(compressed)
	return err
}

func ReadArtifact(r io.Reader) (*Artifact, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	if len(data) < 8 {
		return nil, fmt.Errorf("%w: truncated header", ErrBadArtifact)
	}
	if string(data[:4]) != artifactMagic {
		return nil, fmt.Errorf("%w: bad magic", ErrBadArtifact)
	}
	version := binary.BigEndian.Uint16(data[4:6])
	if version > artifactVersion {
		return nil, fmt.Errorf("%w: got %d, want <= %d", ErrArtifactVersion, version, artifactVersion)
	}
	flags := binary.BigEndian.Uint16(data[6:8])
	body := data[8:]
	if flags&artifactFlagZstd != 0 {
		body, err = decompressPayload(body)
		if err != nil {
			return nil, err
		}
	}
	return decodeArtifactBody(body)
}

func compressPayload(body []byte) ([]byte, error) {
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	if err == nil {
		return enc.EncodeAll(body, nil), nil
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, werr := gz.Write(body); werr != nil {
		return nil, werr
	}
	if werr := gz.Close(); werr != nil {
		return nil, werr
	}
	return buf.Bytes(), nil
}

func decompressPayload(body []byte) ([]byte, error) {
	dec, err := zstd.NewReader(nil)
	if err == nil {
		out, decErr := dec.DecodeAll(body, nil)
		dec.Close()
		if decErr == nil {
			return out, nil
		}
	}
	return gunzip(body)
}

func gunzip(body []byte) ([]byte, error) {
	gz, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrBadArtifact, err)
	}
	defer gz.Close()
	out, err := io.ReadAll(gz)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrBadArtifact, err)
	}
	return out, nil
}

func encodeArtifactBody(defaultAction Action, rules []Rule) ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte(actionCode(defaultAction))
	writeUvarint(&buf, uint64(len(rules)))
	for _, rule := range rules {
		if rule.HasRef() {
			return nil, fmt.Errorf("shrules: rule on line %d still references %s; compile the catalog first",
				rule.Line, rule.Ref.Text())
		}
		if !rule.Selector.Kind.valid() {
			return nil, fmt.Errorf("shrules: rule on line %d has an unknown selector kind", rule.Line)
		}
		buf.WriteByte(actionCode(rule.Action))
		buf.WriteByte(byte(rule.Selector.Kind))
		writeUvarint(&buf, uint64(len(rule.Selector.Value)))
		buf.WriteString(rule.Selector.Value)
	}
	return buf.Bytes(), nil
}

func actionCode(a Action) byte {
	switch a {
	case ActionBypass:
		return 1
	case ActionBlock:
		return 2
	case ActionProxy:
		return 3
	}
	return 0
}

func decodeAction(code byte) (Action, bool) {
	switch code {
	case 1:
		return ActionBypass, true
	case 2:
		return ActionBlock, true
	case 3:
		return ActionProxy, true
	}
	return "", false
}

func writeUvarint(buf *bytes.Buffer, v uint64) {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], v)
	buf.Write(tmp[:n])
}

func decodeArtifactBody(body []byte) (*Artifact, error) {
	if len(body) < 1 {
		return nil, fmt.Errorf("%w: empty body", ErrBadArtifact)
	}
	action, ok := decodeAction(body[0])
	if !ok {
		return nil, fmt.Errorf("%w: unknown default action code %d", ErrBadArtifact, body[0])
	}
	art := &Artifact{DefaultAction: action}
	rest := body[1:]
	count, n := binary.Uvarint(rest)
	if n <= 0 {
		return nil, fmt.Errorf("%w: bad rule count", ErrBadArtifact)
	}
	rest = rest[n:]
	art.Rules = make([]Rule, 0, minInt(count, 1<<20))
	for i := uint64(0); i < count; i++ {
		if len(rest) < 2 {
			return nil, fmt.Errorf("%w: truncated rule", ErrBadArtifact)
		}
		act, ok := decodeAction(rest[0])
		if !ok {
			return nil, fmt.Errorf("%w: unknown action code %d", ErrBadArtifact, rest[0])
		}
		kind := Kind(rest[1])
		if !kind.valid() {
			return nil, fmt.Errorf("%w: unknown selector kind %d", ErrBadArtifact, rest[1])
		}
		rest = rest[2:]
		length, m := binary.Uvarint(rest)
		if m <= 0 || uint64(len(rest[m:])) < length {
			return nil, fmt.Errorf("%w: truncated selector", ErrBadArtifact)
		}
		value := string(rest[m : m+int(length)])
		rest = rest[m+int(length):]
		art.Rules = append(art.Rules, Rule{
			Action:   act,
			Selector: Selector{Kind: kind, Value: value},
		})
	}
	if len(rest) != 0 {
		return nil, fmt.Errorf("%w: %d trailing bytes", ErrBadArtifact, len(rest))
	}
	return art, nil
}

func minInt(a uint64, b int) int {
	if a > uint64(b) {
		return b
	}
	return int(a)
}

func ProfileFromArtifact(name string, art *Artifact) (*Profile, error) {
	if art == nil {
		return nil, fmt.Errorf("shrules: nil artifact")
	}
	return NewProfile(name, art.Rules, art.DefaultAction, nil)
}

func CompileText(name, text string, defaultAction Action, resolve Resolver) (*Artifact, error) {
	rules, err := Parse(text)
	if err != nil {
		return nil, err
	}
	profile, err := NewProfile(name, rules, defaultAction, resolverFunc(resolve))
	if err != nil {
		return nil, err
	}
	expanded := profile.Rules()
	resolved := make([]Rule, 0, len(expanded))
	for _, rule := range expanded {
		action := rule.Action
		if action == "" {
			action = profile.DefaultAction()
		}
		resolved = append(resolved, Rule{Action: action, Selector: rule.Selector, Line: rule.Line})
	}
	return &Artifact{DefaultAction: profile.DefaultAction(), Rules: resolved}, nil
}

type Resolver interface {
	Resolve(ref Ref) ([]Selector, error)
}

func resolverFunc(r Resolver) func(Ref) ([]Selector, error) {
	if r == nil {
		return nil
	}
	return r.Resolve
}

type CatalogResolver struct {
	Sites *Catalog
	IPs   *Catalog
}

func (r *CatalogResolver) Resolve(ref Ref) ([]Selector, error) {
	if r == nil {
		return nil, fmt.Errorf("%s: no catalog source configured", ref.Text())
	}
	var catalog *Catalog
	switch ref.Kind {
	case RefSite:
		catalog = r.Sites
	case RefIP:
		catalog = r.IPs
	}
	if catalog == nil {
		return nil, fmt.Errorf("%s: no catalog configured for this selector type", ref.Text())
	}
	selectors := catalog.Selectors(ref.Tag)
	if len(selectors) == 0 {
		if !catalog.Has(ref.Tag) {
			return nil, fmt.Errorf("%s: category not found (catalog has %d categories; tags are case-insensitive)",
				ref.Text(), catalog.Entries())
		}
		if skipped := catalog.Attributed(ref.Tag); skipped > 0 {
			return nil, fmt.Errorf("%s: category holds only @attribute-filtered entries (%d skipped); attributes are not supported",
				ref.Text(), skipped)
		}
		return nil, fmt.Errorf("%s: category is empty", ref.Text())
	}
	return selectors, nil
}

func References(text string) ([]Ref, error) {
	rules, err := Parse(text)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{}, 8)
	out := make([]Ref, 0, 8)
	for _, rule := range rules {
		if !rule.HasRef() {
			continue
		}
		key := rule.Ref.Text()
		normalized := strings.ToUpper(key)
		if _, ok := seen[normalized]; ok {
			continue
		}
		seen[normalized] = struct{}{}
		out = append(out, rule.Ref)
	}
	return out, nil
}

func TrimBOM(s string) string {
	return strings.TrimPrefix(s, "\ufeff")
}
