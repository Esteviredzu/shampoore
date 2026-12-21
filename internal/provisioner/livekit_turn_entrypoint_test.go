package provisioner

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func livekitEntrypoint(t *testing.T, domain string) (script string, source string) {
	t.Helper()
	files := livekitRelayFiles(t, "https://"+domain, false)
	composeFile, ok := files["docker-compose.yml"]
	if !ok {
		t.Fatalf("compose is missing: %v", files)
	}
	var compose struct {
		Services map[string]struct {
			Entrypoi []string `yaml:"entrypoint"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(composeFile.Data, &compose); err != nil {
		t.Fatalf("compose is not valid YAML: %v\n%s", err, composeFile.Data)
	}
	service, ok := compose.Services["relay-route-12"]
	if !ok {
		t.Fatalf("LiveKit service is missing: %v", compose.Services)
	}
	if len(service.Entrypoi) != 3 {
		t.Fatalf("entrypoint = %#v, want [/bin/sh -c <script>]", service.Entrypoi)
	}
	return service.Entrypoi[2], string(composeFile.Data)
}

func stubLiveKit(t *testing.T) (binDir, outFile string) {
	t.Helper()
	dir := t.TempDir()
	binDir = filepath.Join(dir, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	outFile = filepath.Join(dir, "env.out")
	script := "#!/bin/sh\n" +
		"{\n" +
		"  echo \"cert=${LIVEKIT_TURN_CERT:-}\"\n" +
		"  echo \"key=${LIVEKIT_TURN_KEY:-}\"\n" +
		"  echo \"enabled=${LIVEKIT_TURN_ENABLED:-}\"\n" +
		"  echo \"node_ip=${NODE_IP:-}\"\n" +
		"  echo \"args=$*\"\n" +
		"} > " + outFile + "\n"
	if err := os.WriteFile(filepath.Join(binDir, "livekit-server"), []byte(script), 0o755); err != nil {
		t.Fatalf("write stub: %v", err)
	}
	return binDir, outFile
}

func composeUnescape(script string) string {
	return strings.ReplaceAll(script, "$$", "$")
}

func runEntrypoint(t *testing.T, script, certsRoot, stubBin string) string {
	t.Helper()
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("sh is not available")
	}

	patched := strings.NewReplacer(
		"/turn-certs", certsRoot,
		"/livekit-server", filepath.Join(stubBin, "livekit-server"),
		"/etc/livekit.yaml", filepath.Join(certsRoot, "livekit.yaml"),
	).Replace(composeUnescape(script))

	cmd := exec.Command("sh", "-c", patched)
	cmd.Env = append(os.Environ(),
		"PATH="+stubBin+":"+os.Getenv("PATH"),
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("entrypoint failed: %v\n%s\n--- script ---\n%s", err, out, patched)
	}
	return patched
}

func readEnvFile(t *testing.T, path string) map[string]string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read env file: %v", err)
	}
	out := map[string]string{}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		out[k] = v
	}
	return out
}

func writeCaddyCert(t *testing.T, root, issuerDir, domain, certBody, keyBody string) (string, string) {
	t.Helper()
	dir := filepath.Join(root, "caddy", "certificates", issuerDir, domain)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir certs: %v", err)
	}
	cert := filepath.Join(dir, domain+".crt")
	key := filepath.Join(dir, domain+".key")
	if err := os.WriteFile(cert, []byte(certBody), 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(key, []byte(keyBody), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return cert, key
}

func TestLiveKitEntrypointFindsCaddyCertificate(t *testing.T) {
	issuers := map[string]string{
		"letsencrypt": "acme-v02.api.letsencrypt.org-directory",
		"zerossl":     "acme.zerossl.com-v2-dv90",
		"custom-acme": "acme.internal.example.com-directory",
	}
	for name, issuer := range issuers {
		t.Run(name, func(t *testing.T) {
			const domain = "lk.example.com"
			script, _ := livekitEntrypoint(t, domain)
			stubBin, outFile := stubLiveKit(t)
			certsRoot := t.TempDir()
			wantCert, wantKey := writeCaddyCert(t, certsRoot, issuer, domain, "CERT", "KEY")

			runEntrypoint(t, script, certsRoot, stubBin)

			env := readEnvFile(t, outFile)
			if env["cert"] != wantCert {
				t.Fatalf("LIVEKIT_TURN_CERT = %q, want %q", env["cert"], wantCert)
			}
			if env["key"] != wantKey {
				t.Fatalf("LIVEKIT_TURN_KEY = %q, want %q", env["key"], wantKey)
			}
			if env["enabled"] != "" {
				t.Fatalf("TURN was force-disabled despite a certificate: %q", env["enabled"])
			}
			if !strings.Contains(env["args"], "--config") {
				t.Fatalf("livekit-server was not started with the config: %q", env["args"])
			}
		})
	}
}

func TestLiveKitEntrypointStartsWithoutCertificate(t *testing.T) {
	const domain = "lk.example.com"
	script, compose := livekitEntrypoint(t, domain)
	stubBin, outFile := stubLiveKit(t)
	certsRoot := t.TempDir()

	patched := runEntrypoint(t, script, certsRoot, stubBin)

	env := readEnvFile(t, outFile)
	if env["enabled"] != "false" {
		t.Fatalf("LIVEKIT_TURN_ENABLED = %q, want false when no certificate exists", env["enabled"])
	}
	if env["cert"] != "" || env["key"] != "" {
		t.Fatalf("certificate paths were exported without a certificate: %q/%q", env["cert"], env["key"])
	}
	if !strings.Contains(env["args"], "--config") {
		t.Fatalf("livekit-server was not started: %q", env["args"])
	}

	if !strings.Contains(patched, "starting without TURN") {
		t.Fatalf("entrypoint has no diagnostic for the missing certificate:\n%s", patched)
	}
	if !strings.Contains(compose, "caddy_data:/turn-certs:ro") {
		t.Fatalf("compose does not mount the Caddy data volume:\n%s", compose)
	}
}

func TestLiveKitEntrypointIgnoresEmptyCertificate(t *testing.T) {
	const domain = "lk.example.com"
	script, _ := livekitEntrypoint(t, domain)
	stubBin, outFile := stubLiveKit(t)
	certsRoot := t.TempDir()
	writeCaddyCert(t, certsRoot, "acme-v02.api.letsencrypt.org-directory", domain, "", "")

	runEntrypoint(t, script, certsRoot, stubBin)

	env := readEnvFile(t, outFile)
	if env["enabled"] != "false" {
		t.Fatalf("LIVEKIT_TURN_ENABLED = %q, want false for an empty certificate", env["enabled"])
	}
}

func TestLiveKitEntrypointIgnoresForeignDomainCertificate(t *testing.T) {
	const domain = "lk.example.com"
	script, _ := livekitEntrypoint(t, domain)
	stubBin, outFile := stubLiveKit(t)
	certsRoot := t.TempDir()
	writeCaddyCert(t, certsRoot, "acme-v02.api.letsencrypt.org-directory", "other.example.com", "CERT", "KEY")

	runEntrypoint(t, script, certsRoot, stubBin)

	env := readEnvFile(t, outFile)
	if env["enabled"] != "false" {
		t.Fatalf("a foreign certificate was accepted: cert=%q", env["cert"])
	}
}

func TestLiveKitEntrypointIsValidShell(t *testing.T) {
	type shellCheck struct {
		bin  string
		args []string
	}
	checks := []shellCheck{
		{bin: "dash", args: []string{"-n"}},
		{bin: "busybox", args: []string{"sh", "-n"}},
		{bin: "bash", args: []string{"--posix", "-n"}},
	}
	ran := false
	for _, check := range checks {
		path, err := exec.LookPath(check.bin)
		if err != nil {
			continue
		}
		ran = true
		script, _ := livekitEntrypoint(t, "lk.example.com")
		stubBin, _ := stubLiveKit(t)
		patched := strings.NewReplacer(
			"/turn-certs", t.TempDir(),
			"/livekit-server", filepath.Join(stubBin, "livekit-server"),
		).Replace(composeUnescape(script))

		cmd := exec.Command(path, check.args...)
		cmd.Stdin = strings.NewReader(patched)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s %s rejected the entrypoint: %v\n%s\n--- script ---\n%s",
				check.bin, strings.Join(check.args, " "), err, out, patched)
		}
	}
	if !ran {
		t.Skip("no shell available for a syntax check")
	}
}

func hasUnguardedDollar(script string) bool {
	for i := 0; i < len(script); i++ {
		if script[i] != '$' {
			continue
		}
		if i+1 < len(script) && script[i+1] == '$' {
			i++
			continue
		}
		return true
	}
	return false
}

func TestHasUnguardedDollarDetectsComposeInterpolation(t *testing.T) {
	cases := map[string]bool{
		"":                      false,
		"echo $$domain":         false,
		"cert=$$(find x)":       false,
		"sibling=$${cert%.crt}": false,
		"echo $domain":          true,
		"$$ok $bad":             true,
		"a$":                    true,
	}
	for script, want := range cases {
		if got := hasUnguardedDollar(script); got != want {
			t.Fatalf("hasUnguardedDollar(%q) = %v, want %v", script, got, want)
		}
	}
}
