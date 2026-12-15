package main

import (
	"bytes"
	"net/netip"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/shrules"
)

func buildGeositeCatalog(t *testing.T, tag string, domains []string) []byte {
	t.Helper()
	var attr bytes.Buffer
	for _, domain := range domains {

		writeProtoString(&attr, 1, domain)
	}

	var domainMsg bytes.Buffer
	writeProtoBytes(&domainMsg, 2, attr.Bytes())

	var site bytes.Buffer
	writeProtoString(&site, 1, tag)
	writeProtoBytes(&site, 2, domainMsg.Bytes())

	var list bytes.Buffer
	writeProtoBytes(&list, 1, site.Bytes())
	return list.Bytes()
}

func writeProtoString(buf *bytes.Buffer, field int, value string) {
	writeProtoBytes(buf, field, []byte(value))
}

func writeProtoBytes(buf *bytes.Buffer, field int, value []byte) {
	buf.WriteByte(byte(field<<3 | 2))
	writeUvarintMain(buf, uint64(len(value)))
	buf.Write(value)
}

func writeUvarintMain(buf *bytes.Buffer, v uint64) {
	for v >= 0x80 {
		buf.WriteByte(byte(v) | 0x80)
		v >>= 7
	}
	buf.WriteByte(byte(v))
}

func mustAddr(t *testing.T, raw string) netip.Addr {
	t.Helper()
	addr, err := netip.ParseAddr(raw)
	if err != nil {
		t.Fatalf("parse addr %q: %v", raw, err)
	}
	return addr
}

func TestBuildGeositeCatalogIsParseable(t *testing.T) {
	data := buildGeositeCatalog(t, "category-ads-all", []string{"ads.example"})
	catalog, err := shrules.ParseCatalog(bytes.NewReader(data), shrules.RefSite)
	if err != nil {
		t.Fatalf("ParseCatalog: %v", err)
	}
	if !catalog.Has("category-ads-all") {
		t.Fatalf("catalog tags = %v", catalog.Tags())
	}
}
