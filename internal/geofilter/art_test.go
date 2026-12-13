package geofilter

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/shrules"
)

func TestArtifactOnlyProfileViewIsSmall(t *testing.T) {
	dir := t.TempDir()
	var text stringsBuilder
	for i := 0; i < 50000; i++ {
		text.writeString("block domain:host")
		text.writeInt(i)
		text.writeString(".example.com\n")
	}
	art, err := shrules.CompileText("big", text.String(), ActionProxy, nil)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytesBuffer
	if err := shrules.WriteArtifact(&buf, art.DefaultAction, art.Rules); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "big.shrules"), buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(dir, "rules.state.json"), []byte(`{"big": true}`), 0o644)

	f := NewFilter(ActionProxy)
	if err := f.LoadDir(dir); err != nil {
		t.Fatal(err)
	}
	rules := f.Rules()
	if rules[0].Count != 50000 {
		t.Fatalf("count = %d", rules[0].Count)
	}
	if len(rules[0].Lines) != 0 {
		t.Fatalf("artifact profile leaked %d lines", len(rules[0].Lines))
	}
	if !f.HasDomainRules() {
		t.Fatal("artifact domain rules not detected")
	}
}

type stringsBuilder struct{ b []byte }

func (s *stringsBuilder) writeString(v string) { s.b = append(s.b, v...) }
func (s *stringsBuilder) writeInt(v int) {
	if v == 0 {
		s.b = append(s.b, '0')
		return
	}
	var d [20]byte
	i := len(d)
	for v > 0 {
		i--
		d[i] = byte('0' + v%10)
		v /= 10
	}
	s.b = append(s.b, d[i:]...)
}
func (s *stringsBuilder) String() string { return string(s.b) }
