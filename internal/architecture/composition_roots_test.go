package architecture

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

var repoRootPath = func() string {
	root, err := filepath.Abs("../..")
	if err != nil {
		panic(err)
	}
	return root
}()

func buildSymbols(t *testing.T, cmdDir string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "bin")

	build := exec.Command("go", "build", "-o", bin, cmdDir)
	build.Dir = repoRootPath
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build %s: %v\n%s", cmdDir, err, out)
	}
	out, err := exec.Command("go", "tool", "nm", bin).Output()
	if err != nil {
		t.Fatalf("go tool nm: %v", err)
	}
	return string(out)
}

func hasCodeSymbol(syms, token string) bool {
	for _, line := range strings.Split(syms, "\n") {
		if !strings.Contains(line, token) {
			continue
		}

		if strings.Contains(line, "..inittask") || strings.Contains(line, "..inittask.") {
			continue
		}
		return true
	}
	return false
}

func TestMetadataBinariesDropBuildImplementations(t *testing.T) {

	cmds := map[string][]string{
		"./cmd/shampoore-panel": {
			"livekit/server-sdk-go/v2.(*RoomService)",
			"minio/minio-go/v7.(*Client)",
			"httpstream.(*Handler)",
			"muserserver.BuildUserRegistry",
			"transport/silo.NewPipe",
			"transport/vks3.NewPipe",
		},
		"./cmd/shampoore-relay": {
			"livekit/server-sdk-go/v2.(*RoomService)",
			"muserserver.BuildUserRegistry",
			"transport/silo.NewPipe",
			"transport/vks3.NewPipe",
		},
	}
	for dir, banned := range cmds {
		syms := buildSymbols(t, dir)
		for _, token := range banned {
			if hasCodeSymbol(syms, token) {
				t.Errorf("%s still links %s", dir, token)
			}
		}
	}
}

func TestClientAndServerBinariesKeepTheirOwnImplementations(t *testing.T) {
	clientSyms := buildSymbols(t, "./cmd/shampoore-client")

	for _, want := range []string{"provider/livekit.NewProvider", "transport/silo.NewPipe", "transport/vks3.newPipeWithStore"} {
		if !hasCodeSymbol(clientSyms, want) {
			t.Errorf("client binary is missing %s", want)
		}
	}

	serverSyms := buildSymbols(t, "./cmd/shampoore-server")
	for _, want := range []string{"muserserver.BuildUserRegistry", "httpstream.NewHandler"} {
		if !hasCodeSymbol(serverSyms, want) {
			t.Errorf("server binary is missing %s", want)
		}
	}
}

func TestServerBinaryDropsClientOnlyImplementations(t *testing.T) {
	syms := buildSymbols(t, "./cmd/shampoore-server")
	if hasCodeSymbol(syms, "provider/livekit.NewProvider") {
		t.Error("server binary still links the client LiveKit provider")
	}
}
