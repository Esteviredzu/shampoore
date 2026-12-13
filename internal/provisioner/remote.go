package provisioner

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"

	"github.com/Esteviredzu/shampoore/internal/capability"
	"github.com/Esteviredzu/shampoore/internal/panelstore"
)

type File struct {
	Name string
	Mode int64
	Data []byte
}

type Remote interface {
	Run(ctx context.Context, command string) (string, error)
	Upload(ctx context.Context, dir string, files []File, sudo bool) error
	Close() error
}

type sshRemote struct {
	client *ssh.Client
}

func KnownHostsCallback(paths []string) (ssh.HostKeyCallback, error) {
	files := make([]string, 0, len(paths))
	for _, path := range paths {
		path = strings.TrimSpace(path)
		if path == "" {
			continue
		}
		if _, err := os.Stat(path); err != nil {
			return nil, fmt.Errorf("provisioner: known_hosts %s: %w", path, err)
		}
		files = append(files, path)
	}
	if len(files) == 0 {
		return nil, errors.New("provisioner: no known_hosts files configured")
	}
	callback, err := knownhosts.New(files...)
	if err != nil {
		return nil, fmt.Errorf("provisioner: load known_hosts: %w", err)
	}
	return callback, nil
}

func dialSSH(ctx context.Context, node panelstore.Node, hostKey ssh.HostKeyCallback) (Remote, error) {
	var auths []ssh.AuthMethod
	if strings.TrimSpace(node.SSHPrivateKey) != "" {
		signer, err := ssh.ParsePrivateKey([]byte(node.SSHPrivateKey))
		if err != nil {
			if strings.TrimSpace(node.SSHPassword) == "" {
				return nil, fmt.Errorf("provisioner: parse private key: %w", err)
			}
		} else {
			auths = append(auths, ssh.PublicKeys(signer))
		}
	}
	if strings.TrimSpace(node.SSHPassword) != "" {
		auths = append(auths, ssh.Password(node.SSHPassword))
	}
	if len(auths) == 0 {
		return nil, errors.New("provisioner: no ssh authentication method configured")
	}
	if hostKey == nil {
		hostKey = ssh.InsecureIgnoreHostKey()
	}

	addr := net.JoinHostPort(node.SSHHost, strconv.Itoa(node.SSHPort))
	dialer := net.Dialer{Timeout: 15 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("provisioner: dial %s: %w", addr, err)
	}

	cfg := &ssh.ClientConfig{
		User:            node.SSHUser,
		Auth:            auths,
		HostKeyCallback: hostKey,
		Timeout:         15 * time.Second,
	}
	cc, chans, reqs, err := ssh.NewClientConn(conn, addr, cfg)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("provisioner: ssh handshake %s: %w", addr, err)
	}
	return &sshRemote{client: ssh.NewClient(cc, chans, reqs)}, nil
}

func (r *sshRemote) Close() error {
	if r == nil || r.client == nil {
		return nil
	}
	return r.client.Close()
}

func (r *sshRemote) Run(ctx context.Context, command string) (string, error) {
	session, err := r.client.NewSession()
	if err != nil {
		return "", fmt.Errorf("provisioner: ssh session: %w", err)
	}
	defer session.Close()

	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = session.Close()
		case <-done:
		}
	}()
	out, err := session.CombinedOutput(command)
	close(done)
	if ctx.Err() != nil {
		return string(out), ctx.Err()
	}
	if err != nil {
		return string(out), fmt.Errorf("command %q: %w", command, err)
	}
	return string(out), nil
}

func (r *sshRemote) Upload(ctx context.Context, dir string, files []File, sudo bool) error {

	var archive bytes.Buffer
	if err := writeUploadArchive(&archive, files); err != nil {
		return fmt.Errorf("provisioner: build upload archive: %w", err)
	}

	session, err := r.client.NewSession()
	if err != nil {
		return fmt.Errorf("provisioner: ssh upload session: %w", err)
	}
	defer session.Close()

	session.Stdin = bytes.NewReader(archive.Bytes())
	var stderr bytes.Buffer
	session.Stderr = &stderr

	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = session.Close()
		case <-done:
		}
	}()

	prefix := ""
	if sudo {
		prefix = "sudo -n "
	}
	cmd := prefix + "mkdir -p " + capability.ShellQuote(dir) + " && " + prefix + "tar -xzf - -C " + capability.ShellQuote(dir)
	err = session.Run(cmd)
	close(done)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return fmt.Errorf("provisioner: upload: %w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

func writeUploadArchive(w io.Writer, files []File) error {
	gz := gzip.NewWriter(w)
	tw := tar.NewWriter(gz)

	err := func() error {
		for _, f := range files {
			if err := validateArchiveName(f.Name); err != nil {
				return fmt.Errorf("file %q: %w", f.Name, err)
			}
			hdr := &tar.Header{
				Name:     f.Name,
				Mode:     f.Mode,
				Size:     int64(len(f.Data)),
				Typeflag: tar.TypeReg,
			}
			if err := tw.WriteHeader(hdr); err != nil {
				return fmt.Errorf("file %q: write header: %w", f.Name, err)
			}
			if _, err := tw.Write(f.Data); err != nil {
				return fmt.Errorf("file %q: write data: %w", f.Name, err)
			}
		}
		return nil
	}()
	if closeErr := tw.Close(); err == nil && closeErr != nil {
		err = fmt.Errorf("close tar: %w", closeErr)
	}
	if closeErr := gz.Close(); err == nil && closeErr != nil {
		err = fmt.Errorf("close gzip: %w", closeErr)
	}
	return err
}

func validateArchiveName(name string) error {
	if name == "" {
		return errors.New("empty name")
	}
	if strings.HasPrefix(name, "/") {
		return fmt.Errorf("absolute path %q is not allowed", name)
	}
	clean := path.Clean(name)
	if clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return fmt.Errorf("path %q escapes the upload directory", name)
	}
	return nil
}

const (
	hostRoot   = "/opt/shampoore"
	hostBinDir = hostRoot + "/bin"
)

func cleanupStagedBinariesCommand(sudo string) string {
	return cleanupStagedBinariesIn(sudo, hostBinDir)
}

func cleanupStagedBinariesIn(sudo, dir string) string {
	return sudo + "sh -c " + capability.ShellQuote("rm -f "+capability.ShellQuote(dir)+"/*.tmp")
}

func stagedBinaryFiles(files []File) []File {
	staged := make([]File, 0, len(files))
	for _, file := range files {
		staged = append(staged, File{Name: file.Name + ".tmp", Mode: 0o755, Data: file.Data})
	}
	return staged
}

func prepareBinaryDirCommand(sudo string) string {
	return prepareBinaryDirIn(sudo, hostBinDir)
}

func prepareBinaryDirIn(sudo, dirName string) string {
	dir := capability.ShellQuote(dirName)
	script := "set -e\n" +
		"umask 022\n" +
		"mkdir -p " + dir + "\n" +
		"rm -f " + dir + "/*.tmp\n" +
		"if ! chown root:shampoore " + dir + " 2>/dev/null; then\n" +
		"  if command -v groupadd >/dev/null 2>&1; then\n" +
		"    groupadd --system shampoore >/dev/null 2>&1 || true\n" +
		"  fi\n" +
		"  chown root:shampoore " + dir + " 2>/dev/null ||\n" +
		"    echo 'warning: group shampoore is unavailable; keeping the directory owner' >&2\n" +
		"fi\n" +
		"chmod 775 " + dir + "\n"
	return sudo + "sh -c " + capability.ShellQuote(script)
}

func commitBinariesCommand(sudo string, staged []File) string {
	return commitBinariesIn(sudo, hostRoot, staged)
}

func commitBinariesIn(sudo, root string, staged []File) string {
	var script strings.Builder
	script.WriteString("set -e\n")
	for _, file := range staged {
		tmp := path.Join(root, file.Name)
		script.WriteString("chown root:root " + capability.ShellQuote(tmp) + " 2>/dev/null || true\n")
		script.WriteString("chmod 755 " + capability.ShellQuote(tmp) + "\n")
	}
	for _, file := range staged {
		tmp := path.Join(root, file.Name)
		target := path.Join(root, strings.TrimSuffix(file.Name, ".tmp"))
		script.WriteString("mv -f " + capability.ShellQuote(tmp) + " " + capability.ShellQuote(target) + "\n")
	}
	return sudo + "sh -c " + capability.ShellQuote(script.String())
}

type uploadedFileState struct {
	sha  string
	size int64
}

func verifyUploadedFiles(ctx context.Context, remote Remote, root string, files []File, sudo string) (string, error) {
	expected := make(map[string]uploadedFileState, len(files))
	var paths []string
	for _, file := range files {
		if len(file.Data) == 0 {
			continue
		}
		target := path.Join(root, file.Name)
		expected[target] = uploadedFileState{sha: fileSHA256(file.Data), size: int64(len(file.Data))}
		paths = append(paths, capability.ShellQuote(target))
	}
	if len(paths) == 0 {
		return "", nil
	}
	joined := strings.Join(paths, " ")

	hashOut, err := remote.Run(ctx, sudo+"sha256sum "+joined)
	if err != nil {
		return hashOut, fmt.Errorf("verify uploaded files: %w", err)
	}
	sizeOut, err := remote.Run(ctx, sudo+"wc -c "+joined)
	if err != nil {
		return hashOut + sizeOut, fmt.Errorf("verify uploaded files: %w", err)
	}
	out := strings.TrimSpace(hashOut) + "\n" + strings.TrimSpace(sizeOut)

	hashes := parseReportedPairs(hashOut)
	sizes := parseReportedPairs(sizeOut)
	for target, want := range expected {
		got, ok := hashes[target]
		if !ok {
			return out, fmt.Errorf("node did not report sha256 for %s", target)
		}
		if got != want.sha {
			return out, fmt.Errorf("binary %s sha256 %s, want %s", target, got, want.sha)
		}
		raw, ok := sizes[target]
		if !ok {
			return out, fmt.Errorf("node did not report the size of %s", target)
		}
		gotSize, parseErr := strconv.ParseInt(raw, 10, 64)
		if parseErr != nil || gotSize != want.size {
			return out, fmt.Errorf("binary %s size %s, want %d", target, raw, want.size)
		}
	}
	return out, nil
}

func parseReportedPairs(out string) map[string]string {
	pairs := make(map[string]string)
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		name := fields[len(fields)-1]
		if name == "total" {
			continue
		}
		pairs[name] = strings.ToLower(fields[0])
	}
	return pairs
}

func fileSHA256(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
