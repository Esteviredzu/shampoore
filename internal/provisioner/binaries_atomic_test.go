package provisioner

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

func deployWithBinaries(t *testing.T, remote *fakeRemote) *DeployResult {
	t.Helper()
	relay, exit, route := exitFixture()
	store := &fakeStore{nodes: []panelstore.Node{relay, exit}, routes: []panelstore.Route{route}}
	p := New(store, Options{
		PanelURL:    "https://panel.example.com",
		LocalBinDir: writeFakeBinaries(t),
		Dial:        func(context.Context, panelstore.Node) (Remote, error) { return remote, nil },
	})
	result, err := p.DeployNode(context.Background(), exit)
	if err != nil {
		t.Fatalf("deploy: %v", err)
	}
	return result
}

func TestDeployUploadsBinariesToTemporaryPaths(t *testing.T) {
	remote := &fakeRemote{failOnce: map[string]bool{}}
	deployWithBinaries(t, remote)

	uploaded := make(map[string]File, len(remote.uploads))
	for _, file := range remote.uploads {
		uploaded[file.Name] = file
	}
	for _, name := range []string{"bin/shampoore-server.tmp", "bin/shampoore-node-agent.tmp"} {
		file, ok := uploaded[name]
		if !ok {
			t.Fatalf("binary was not staged as %q; uploads: %v", name, keys(uploaded))
		}
		if file.Mode != 0o755 {
			t.Errorf("%s mode = %o, want 755", name, file.Mode)
		}
	}

	for name := range uploaded {
		if strings.HasPrefix(name, "bin/") && !strings.HasSuffix(name, ".tmp") {
			t.Fatalf("binary uploaded directly to %q", name)
		}
	}
}

func TestDeployPromotesBinariesWithAtomicRename(t *testing.T) {
	remote := &fakeRemote{failOnce: map[string]bool{}}
	deployWithBinaries(t, remote)

	install := ""
	for _, cmd := range remote.commands {
		if strings.Contains(cmd, "mv -f") {
			install = cmd
		}
	}
	if install == "" {
		t.Fatalf("no install command ran: %v", remote.commands)
	}
	for _, want := range []string{
		"'/opt/shampoore/bin/shampoore-server.tmp'",
		"'/opt/shampoore/bin/shampoore-server'",
		"'/opt/shampoore/bin/shampoore-node-agent.tmp'",
		"'/opt/shampoore/bin/shampoore-node-agent'",
		"chmod 755",
		"chown root:root",
	} {
		if !strings.Contains(install, want) {
			t.Errorf("install command lacks %q:\n%s", want, install)
		}
	}

	if strings.Contains(install, "cp ") {
		t.Errorf("install command copies instead of renaming:\n%s", install)
	}
}

func TestDeployPreparesBinaryDirectoryOwnership(t *testing.T) {
	remote := &fakeRemote{failOnce: map[string]bool{}}
	deployWithBinaries(t, remote)

	prepared := false
	for _, cmd := range remote.commands {
		if !strings.Contains(cmd, "chmod 775") {
			continue
		}
		prepared = true
		plain := plainShell(cmd)
		for _, want := range []string{
			"mkdir -p '/opt/shampoore/bin'",
			"chown root:shampoore '/opt/shampoore/bin'",
			"groupadd --system shampoore",
			"rm -f '/opt/shampoore/bin'/*.tmp",
			"chmod 775 '/opt/shampoore/bin'",
		} {
			if !strings.Contains(plain, want) {
				t.Errorf("prepare command lacks %q:\n%s", want, cmd)
			}
		}
	}
	if !prepared {
		t.Fatalf("binary directory was not prepared: %v", remote.commands)
	}

	var prepareIdx, uploadIdx = -1, -1
	for i, cmd := range remote.commands {
		if strings.Contains(cmd, "chmod 775") && prepareIdx == -1 {
			prepareIdx = i
		}
	}
	for i := range remote.commands {
		if prepareIdx >= 0 && i > prepareIdx && strings.Contains(remote.commands[i], "mv -f") {
			uploadIdx = i
			break
		}
	}
	if uploadIdx == -1 {
		t.Fatalf("install did not follow directory preparation: %v", remote.commands)
	}
}

func TestDeployRejectsCorruptedBinaryUpload(t *testing.T) {
	remote := &fakeRemote{failOnce: map[string]bool{}}
	remote.corruptSize = true

	relay, exit, route := exitFixture()
	store := &fakeStore{nodes: []panelstore.Node{relay, exit}, routes: []panelstore.Route{route}}
	p := New(store, Options{
		PanelURL:    "https://panel.example.com",
		LocalBinDir: writeFakeBinaries(t),
		Dial:        func(context.Context, panelstore.Node) (Remote, error) { return remote, nil },
	})
	_, err := p.DeployNode(context.Background(), exit)
	if err == nil {
		t.Fatal("deploy must fail on a size mismatch")
	}
	if !strings.Contains(err.Error(), "size") {
		t.Fatalf("error = %v, want a size mismatch", err)
	}
	for _, cmd := range remote.commands {
		if strings.Contains(cmd, "mv -f") {
			t.Fatalf("corrupted binary was promoted:\n%s", cmd)
		}
		if strings.Contains(cmd, "rm -f") && strings.Contains(cmd, "*.tmp") {
			return
		}
	}
	t.Fatalf("staged files were not cleaned up: %v", remote.commands)
}

func TestVerifyUploadedFilesChecksHashAndSize(t *testing.T) {
	files := []File{
		{Name: "bin/a.tmp", Data: []byte("aaa")},
		{Name: "bin/b.tmp", Data: []byte("bbbb")},
	}
	remote := &fakeRemote{uploads: files}
	out, err := verifyUploadedFiles(context.Background(), remote, "/opt/shampoore", files, "")
	if err != nil {
		t.Fatalf("verify: %v (out %s)", err, out)
	}

	remote.corruptHash = true
	if _, err := verifyUploadedFiles(context.Background(), remote, "/opt/shampoore", files, ""); err == nil {
		t.Fatal("verify accepted a wrong sha256")
	}

	remote.corruptHash = false
	remote.corruptSize = true
	if _, err := verifyUploadedFiles(context.Background(), remote, "/opt/shampoore", files, ""); err == nil {
		t.Fatal("verify accepted a wrong size")
	}
}

func TestVerifyUploadedFilesReportsMissingUpload(t *testing.T) {
	files := []File{{Name: "bin/a.tmp", Data: []byte("aaa")}}
	remote := &fakeRemote{}
	_, err := verifyUploadedFiles(context.Background(), remote, "/opt/shampoore", files, "")
	if err == nil {
		t.Fatal("verify accepted a missing file")
	}
	if !strings.Contains(err.Error(), "did not report sha256") && !strings.Contains(err.Error(), "did not report the size") {
		t.Fatalf("error = %v, want a missing report", err)
	}
}

func TestParseReportedPairsSkipsTotal(t *testing.T) {
	pairs := parseReportedPairs(" 12 /opt/a\n 34 total\n")
	if pairs["/opt/a"] != "12" {
		t.Fatalf("pairs = %v", pairs)
	}
	if _, ok := pairs["total"]; ok {
		t.Fatalf("total line leaked into pairs: %v", pairs)
	}
}

func TestStagedBinaryFilesKeepsPayload(t *testing.T) {
	staged := stagedBinaryFiles([]File{{Name: "bin/x", Mode: 0o755, Data: []byte("data")}})
	if len(staged) != 1 || staged[0].Name != "bin/x.tmp" || string(staged[0].Data) != "data" {
		t.Fatalf("staged = %+v", staged)
	}
	if staged[0].Mode != 0o755 {
		t.Fatalf("mode = %o", staged[0].Mode)
	}
}

func TestCleanupOfStagedFilesIsQuoted(t *testing.T) {
	cmd := cleanupStagedBinariesCommand("")
	if !strings.Contains(plainShell(cmd), "rm -f '/opt/shampoore/bin'/*.tmp") {
		t.Fatalf("cleanup command = %q", cmd)
	}
}

func plainShell(cmd string) string {
	return strings.ReplaceAll(cmd, `'\''`, `'`)
}

func keys[T any](m map[string]T) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestBinaryInstallShellCommandsRun(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("sh is unavailable")
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(filepath.Join(bin, "shampoore-server"), []byte("old"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, "shampoore-server.tmp"), []byte("new"), 0o755); err != nil {
		t.Fatal(err)
	}

	run := func(cmd string) {
		t.Helper()
		if out, err := exec.Command("sh", "-c", cmd).CombinedOutput(); err != nil {
			t.Fatalf("command failed: %v\n%s\n%s", err, cmd, out)
		}
	}

	run(prepareBinaryDirIn("", bin))

	if err := os.WriteFile(filepath.Join(bin, "shampoore-server.tmp"), []byte("new"), 0o755); err != nil {
		t.Fatal(err)
	}
	run(commitBinariesIn("", root, []File{{Name: "bin/shampoore-server.tmp"}}))

	data, err := os.ReadFile(filepath.Join(bin, "shampoore-server"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "new" {
		t.Fatalf("binary = %q, want the staged payload", data)
	}
	if _, err := os.Stat(filepath.Join(bin, "shampoore-server.tmp")); !os.IsNotExist(err) {
		t.Fatalf("staged file survived the rename: %v", err)
	}
	info, err := os.Stat(bin)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o775 {
		t.Fatalf("dir mode = %o, want 775", got)
	}

	if err := os.WriteFile(filepath.Join(bin, "shampoore-relay.tmp"), []byte("x"), 0o755); err != nil {
		t.Fatal(err)
	}
	run(cleanupStagedBinariesIn("", bin))
	if _, err := os.Stat(filepath.Join(bin, "shampoore-relay.tmp")); !os.IsNotExist(err) {
		t.Fatalf("stale staged file was not cleaned: %v", err)
	}

	if _, err := os.Stat(filepath.Join(bin, "shampoore-server")); err != nil {
		t.Fatalf("live binary was removed: %v", err)
	}
}
