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

func verifyUploadedBinaries(ctx context.Context, remote Remote, files []File, sudo string) (string, error) {
	expected := make(map[string]string)
	var paths []string
	for _, file := range files {
		if !strings.HasPrefix(file.Name, "bin/") || len(file.Data) == 0 {
			continue
		}
		path := path.Join("/opt/shampoore", file.Name)
		expected[path] = fileSHA256(file.Data)
		paths = append(paths, capability.ShellQuote(path))
	}
	if len(paths) == 0 {
		return "", nil
	}
	cmd := sudo + "sha256sum " + strings.Join(paths, " ")
	out, err := remote.Run(ctx, cmd)
	if err != nil {
		return out, fmt.Errorf("verify uploaded binaries: %w", err)
	}
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		got := strings.ToLower(fields[0])
		file := fields[len(fields)-1]
		want, ok := expected[file]
		if !ok {
			continue
		}
		if got != want {
			return out, fmt.Errorf("binary %s sha256 %s, want %s", file, got, want)
		}
		delete(expected, file)
	}
	if len(expected) > 0 {
		missing := make([]string, 0, len(expected))
		for file := range expected {
			missing = append(missing, file)
		}
		return out, fmt.Errorf("node did not report sha256 for %s", strings.Join(missing, ", "))
	}
	return out, nil
}

func fileSHA256(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
