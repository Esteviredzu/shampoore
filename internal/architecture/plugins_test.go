package architecture

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Esteviredzu/shampoore/internal/app"
	"github.com/Esteviredzu/shampoore/internal/capability"
)

func TestRelaySidecarsAreDeclaredByTransportPackage(t *testing.T) {
	sidecars := app.AllRelaySidecars()
	if len(sidecars) == 0 {
		t.Fatal("no relay sidecars are registered")
	}
	seen := map[string]struct{}{}
	for _, sidecar := range sidecars {
		if sidecar.Name == "" {
			t.Errorf("sidecar has an empty name: %+v", sidecar)
		}
		if _, dup := seen[sidecar.Name]; dup {
			t.Errorf("sidecar %q is registered twice", sidecar.Name)
		}
		seen[sidecar.Name] = struct{}{}
		if len(sidecar.Options) == 0 {
			t.Errorf("sidecar %q declares no options", sidecar.Name)
		}
		if sidecar.Enabled == nil || sidecar.Start == nil {
			t.Errorf("sidecar %q must define Enabled and Start", sidecar.Name)
		}
	}
}

func TestRelayAssetHTTPGuardIsGeneric(t *testing.T) {
	assetType := capability.RelayAsset{}
	if assetType.HTTP != nil {
		t.Fatal("zero RelayAsset must not carry an HTTP guard")
	}
	if assetType.ShapeEndpoint {
		t.Fatal("zero RelayAsset must not advertise the shape endpoint")
	}
	d, ok := app.DescriptorFor("silo")
	if !ok {
		t.Fatal("silo descriptor is missing")
	}
	if d.Caps.Relay == nil {
		t.Fatal("silo must expose Relay capabilities")
	}
	asset, err := d.Caps.Relay.RelayAsset(capability.RelayContext{
		Domain: "s3.example.com",
		Secrets: map[string]string{
			"minio_root_user":     "minio-test",
			"minio_root_password": "secret",
			"s3_bucket":           "bucket",
		},
	})
	if err != nil {
		t.Fatalf("relay asset: %v", err)
	}
	if asset.HTTP == nil {
		t.Fatal("silo relay asset must declare an HTTP guard")
	}
	if asset.HTTP.AuthHeader != "Authorization" {
		t.Errorf("auth header = %q", asset.HTTP.AuthHeader)
	}
	if asset.HTTP.ETag == "" {
		t.Error("http guard must set an ETag")
	}
}

func TestRawWSRelayAdvertisesShapeEndpoint(t *testing.T) {
	d, ok := app.DescriptorFor("raw_ws")
	if !ok || d.Caps.Relay == nil {
		t.Fatal("raw_ws must expose Relay capabilities")
	}
	asset, err := d.Caps.Relay.RelayAsset(capability.RelayContext{
		ServiceName: "relay-test",
		Secrets:     map[string]string{"raw_ws_password": "secret"},
	})
	if err != nil {
		t.Fatalf("relay asset: %v", err)
	}
	if !asset.ShapeEndpoint {
		t.Fatal("raw_ws relay asset must advertise /ws-shape.json")
	}
	if asset.HTTP != nil {
		t.Fatalf("raw_ws must not install an HTTP guard: %+v", asset.HTTP)
	}
}

func TestNoDecoyWebsiteAssetsAreEmbedded(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	walkErr := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			if path == root {
				return nil
			}
			switch info.Name() {
			case ".git", "bin", "dist", "vendor", "example_website", "node_modules":
				return filepath.SkipDir
			}
			return nil
		}
		if strings.ToLower(filepath.Ext(path)) != ".go" {
			return nil
		}
		if strings.HasSuffix(path, "_test.go") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(data, []byte("example_website")) {
			rel, _ := filepath.Rel(root, path)
			t.Errorf("%s references example_website; the decoy site is a reference only", rel)
		}
		return nil
	})
	if walkErr != nil {
		t.Fatal(walkErr)
	}
}
