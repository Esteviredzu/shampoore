package silo

import (
	"bytes"
	_ "embed"
	"fmt"
	"strings"
	"text/template"

	"github.com/Esteviredzu/shampoore/internal/capability"
)

//go:embed relay_compose.yml.tmpl
var relayComposeTemplate string

type relayProvider struct{}

func (relayProvider) RelayUpstream() string { return "silo:9000" }

func (relayProvider) RelaySecrets() []string {
	return []string{"minio_root_user", "minio_root_password", "s3_bucket"}
}

func (relayProvider) RelayPortSpan() int        { return 1 }
func (relayProvider) RelaySignalPortIndex() int { return 0 }

func (relayProvider) SupportsDecoy() bool { return false }

func (relayProvider) RelayAsset(ctx capability.RelayContext) (capability.RelayAsset, error) {
	bucket := strings.TrimSpace(ctx.Secrets["s3_bucket"])
	if bucket == "" {
		return capability.RelayAsset{}, fmt.Errorf("silo transport is enabled but s3_bucket is empty")
	}
	name := strings.TrimSpace(ctx.ServiceName)
	if name == "" {
		name = "silo"
	}
	port := 0
	if len(ctx.Ports) > 0 {
		port = ctx.Ports[0]
	}
	if port <= 0 {
		port = 9000
	}
	tmpl, err := template.New("silo-relay").Parse(relayComposeTemplate)
	if err != nil {
		return capability.RelayAsset{}, err
	}
	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, struct {
		Name         string
		RootUser     string
		RootPassword string
		Domain       string
		LocalRelay   bool
		Port         int
	}{
		Name:         name,
		RootUser:     ctx.Secrets["minio_root_user"],
		RootPassword: ctx.Secrets["minio_root_password"],
		Domain:       ctx.Domain,
		LocalRelay:   ctx.LocalRelay,
		Port:         port,
	}); err != nil {
		return capability.RelayAsset{}, err
	}
	return capability.RelayAsset{
		Name: name,

		Upstream:      fmt.Sprintf("127.0.0.1:%d", port),
		LocalUpstream: fmt.Sprintf("127.0.0.1:%d", port),
		Compose:       buf.Bytes(),
		HTTP: &capability.RelayHTTPGuard{
			AuthHeader:  "Authorization",
			AuthPattern: "AWS4-HMAC-SHA256 Credential=" + strings.TrimSpace(ctx.Secrets["minio_root_user"]) + "/*",
			BlockPaths:  []string{"/minio/*", "/minio"},
			ETag:        "silo-decoy-v1",
		},
		Steps: []capability.NodeStep{{
			Name:    "create silo bucket",
			Command: "docker exec shampoore-" + name + " mkdir -p " + capability.ShellQuote("/data/"+bucket),
		}},
	}, nil
}
