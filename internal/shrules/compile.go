package shrules

import (
	"bytes"
	"fmt"
	"io"
	"strings"
)

type Source struct {
	Kind RefKind

	Name string

	Data []byte
}

type CompileOptions struct {
	Name string

	Text string

	DefaultAction Action

	Sites *Catalog
	IPs   *Catalog
}

type CompileResult struct {
	Artifact *Artifact

	Bytes []byte

	References []Ref

	Rules int
}

func Compile(opts CompileOptions) (*CompileResult, error) {
	refs, err := References(opts.Text)
	if err != nil {
		return nil, err
	}
	for _, ref := range refs {
		if err := checkCatalogAvailable(ref, opts.Sites, opts.IPs); err != nil {
			return nil, err
		}
	}

	resolver := &CatalogResolver{Sites: opts.Sites, IPs: opts.IPs}
	art, err := CompileText(opts.Name, opts.Text, opts.DefaultAction, resolver)
	if err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	if err := WriteArtifact(&buf, art.DefaultAction, art.Rules); err != nil {
		return nil, err
	}
	return &CompileResult{
		Artifact:   art,
		Bytes:      buf.Bytes(),
		References: refs,
		Rules:      len(art.Rules),
	}, nil
}

func checkCatalogAvailable(ref Ref, sites, ips *Catalog) error {
	switch ref.Kind {
	case RefSite:
		if sites == nil {
			return fmt.Errorf("%s: geosite.dat is not available; provide a source or a URL", ref.Text())
		}
		if !sites.Has(ref.Tag) {
			return fmt.Errorf("%s: category not found in geosite.dat", ref.Text())
		}
	case RefIP:
		if ips == nil {
			return fmt.Errorf("%s: geoip.dat is not available; provide a source or a URL", ref.Text())
		}
		if !ips.Has(ref.Tag) {
			return fmt.Errorf("%s: category not found in geoip.dat", ref.Text())
		}
	}
	return nil
}

func RequiredTags(text string) (siteTags, ipTags []string, err error) {
	refs, err := References(text)
	if err != nil {
		return nil, nil, err
	}
	seenSite := make(map[string]struct{}, len(refs))
	seenIP := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		key := normalizeTagKey(ref.Tag)
		if ref.Kind == RefIP {
			if _, ok := seenIP[key]; ok {
				continue
			}
			seenIP[key] = struct{}{}
			ipTags = append(ipTags, key)
			continue
		}
		if _, ok := seenSite[key]; ok {
			continue
		}
		seenSite[key] = struct{}{}
		siteTags = append(siteTags, key)
	}
	return siteTags, ipTags, nil
}

func UsesCatalog(text string) bool {
	refs, err := References(text)
	return err == nil && len(refs) > 0
}

func PruneCatalog(r io.Reader, kind RefKind, tags []string) (*Catalog, error) {
	want := make(map[string]struct{}, len(tags))
	for _, tag := range tags {
		want[normalizeTagKey(tag)] = struct{}{}
	}
	return ParseCatalogFiltered(r, kind, func(tag string) bool {
		_, ok := want[normalizeTagKey(tag)]
		return ok
	})
}

func PruneAndCompile(opts CompileOptions, siteData, ipData []byte) (*CompileResult, error) {
	siteTags, ipTags, err := RequiredTags(opts.Text)
	if err != nil {
		return nil, err
	}
	if len(siteTags) > 0 {
		if len(siteData) == 0 {
			return nil, fmt.Errorf("%s: no geosite.dat source configured", strings.Join(siteTags, ", "))
		}
		catalog, err := PruneCatalog(bytes.NewReader(siteData), RefSite, siteTags)
		if err != nil {
			return nil, fmt.Errorf("geosite.dat: %w", err)
		}
		opts.Sites = catalog
	}
	if len(ipTags) > 0 {
		if len(ipData) == 0 {
			return nil, fmt.Errorf("%s: no geoip.dat source configured", strings.Join(ipTags, ", "))
		}
		catalog, err := PruneCatalog(bytes.NewReader(ipData), RefIP, ipTags)
		if err != nil {
			return nil, fmt.Errorf("geoip.dat: %w", err)
		}
		opts.IPs = catalog
	}
	return Compile(opts)
}
