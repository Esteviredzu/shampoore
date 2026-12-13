package provisioner

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

func TestExitRuleFilesShipCompiledArtifacts(t *testing.T) {
	dir := t.TempDir()
	artifact := []byte("SHRL\x00\x01\x00\x00fake-artifact")
	if err := os.WriteFile(filepath.Join(dir, "ads.shrules"), artifact, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manual.txt"), []byte("block 10.0.0.0/8\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "rules.state.json"),
		[]byte(`{"ads": true, "manual": true}`), 0o600); err != nil {
		t.Fatal(err)
	}

	p := New(&fakeStore{}, Options{RulesDir: dir})
	out, err := p.exitRuleFiles(context.Background(), panelstore.Node{ID: 1, Name: "exit", IsExit: true})
	if err != nil {
		t.Fatalf("exit rule files: %v", err)
	}
	archive := fileMap(out)
	data, ok := archive["rules/ads.shrules"]
	if !ok {
		t.Fatal("compiled artifact was not shipped")
	}
	if string(data.Data) != string(artifact) {
		t.Fatalf("artifact bytes changed: %q", data.Data)
	}
	if _, ok := archive["rules/manual.txt"]; !ok {
		t.Fatal("text profile was not shipped")
	}
}

func TestExitRuleFilesSkipDisabledArtifacts(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "off.shrules"), []byte("SHRL"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "rules.state.json"), []byte(`{"off": false}`), 0o600); err != nil {
		t.Fatal(err)
	}
	p := New(&fakeStore{}, Options{RulesDir: dir})
	out, err := p.exitRuleFiles(context.Background(), panelstore.Node{ID: 1, Name: "exit", IsExit: true})
	if err != nil {
		t.Fatalf("exit rule files: %v", err)
	}
	if _, ok := fileMap(out)["rules/off.shrules"]; ok {
		t.Fatal("disabled artifact was shipped")
	}
}
