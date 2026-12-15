package app

import (
	"bytes"
	"compress/zlib"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
)

func bundleTestSetting(name, kind string) Settings {
	return Settings{
		Name:               name,
		Type:               kind,
		UserID:             "alice",
		ExitNodeID:         "2",
		EncryptionPassword: "alice-key",
		Transport:          json.RawMessage(`{"hash":"abc"}`),
		Advanced:           NewValues(),
	}
}

func TestBundleRoundTrip(t *testing.T) {
	in := []Settings{
		bundleTestSetting("alpha", urlPayloadTestKind),
		bundleTestSetting("beta", urlPayloadTestKind),
	}
	link, err := EncodeBundle(in)
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	if !strings.HasPrefix(link, URLScheme+"://") {
		t.Fatalf("bundle = %q, want the %s:// prefix", link, URLScheme)
	}
	if !IsBundle(link) {
		t.Fatalf("IsBundle(%q) = false", link)
	}
	out, err := DecodeBundle(link)
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if len(out) != len(in) {
		t.Fatalf("configs = %d, want %d", len(out), len(in))
	}
	for i := range in {
		if out[i].Name != in[i].Name || out[i].Type != in[i].Type {
			t.Fatalf("config[%d] = %q/%q, want %q/%q", i, out[i].Name, out[i].Type, in[i].Name, in[i].Type)
		}
		if out[i].UserID != "alice" || out[i].EncryptionPassword != "alice-key" {
			t.Fatalf("config[%d] lost identity: %q/%q", i, out[i].UserID, out[i].EncryptionPassword)
		}
	}
}

func TestParseSubscriptionSourceReadsBundlesAndLegacyLinks(t *testing.T) {
	settings := bundleTestSetting("bundle", urlPayloadTestKind)
	link, err := EncodeBundle([]Settings{settings})
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	parsed, err := ParseSubscriptionSource(link)
	if err != nil {
		t.Fatalf("ParseSubscriptionSource(bundle): %v", err)
	}
	if len(parsed) != 1 || parsed[0].Type != urlPayloadTestKind {
		t.Fatalf("bundle parsed = %+v", parsed)
	}

	legacy, err := EncodeURL(&settings)
	if err != nil {
		t.Fatalf("EncodeURL: %v", err)
	}
	if IsBundle(legacy) {
		t.Fatalf("IsBundle(%q) = true for a legacy link", legacy)
	}
	old, err := ParseSubscriptionSource(legacy)
	if err != nil {
		t.Fatalf("ParseSubscriptionSource(legacy): %v", err)
	}
	if len(old) != 1 || old[0].UserID != "alice" {
		t.Fatalf("legacy parsed = %+v", old)
	}

	raw, _ := json.Marshal(settings)
	plain, err := ParseSubscriptionSource(string(raw))
	if err != nil {
		t.Fatalf("ParseSubscriptionSource(json): %v", err)
	}
	if len(plain) != 1 || plain[0].Type != urlPayloadTestKind {
		t.Fatalf("json parsed = %+v", plain)
	}
}

func TestDecodeBundleRejectsBrokenPayloads(t *testing.T) {
	if _, err := DecodeBundle(URLScheme + "://not-base64!!!"); err == nil {
		t.Fatal("a broken base64 payload was accepted")
	}

	junk := base64.RawURLEncoding.EncodeToString([]byte("plain text"))
	if _, err := DecodeBundle(URLScheme + "://" + junk); err == nil {
		t.Fatal("a non-zlib payload was accepted")
	}
	if _, err := DecodeBundle(URLScheme + "://"); err == nil {
		t.Fatal("an empty payload was accepted")
	}

	if _, err := DecodeBundle(URLScheme + "://?type=raw_ws"); err == nil {
		t.Fatal("a legacy link was decoded as a bundle")
	}
}

func TestDecodeBundleRejectsZipBombs(t *testing.T) {

	var compressed bytes.Buffer
	zw := zlib.NewWriter(&compressed)
	chunk := make([]byte, 1<<20)
	for i := 0; i < 32; i++ {
		if _, err := zw.Write(chunk); err != nil {
			t.Fatalf("compress: %v", err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	link := URLScheme + "://" + base64.RawURLEncoding.EncodeToString(compressed.Bytes())
	if _, err := DecodeBundle(link); err == nil {
		t.Fatal("a zip bomb was accepted")
	} else if !strings.Contains(err.Error(), "too large") {
		t.Fatalf("zip bomb error = %v, want a size complaint", err)
	}
}

func TestEncodeBundleDropsDefaultAdvancedValues(t *testing.T) {
	s := bundleTestSetting("min", urlPayloadTestKind)
	s.Advanced = defaultAdvanced()
	withDefaults, err := EncodeBundle([]Settings{s})
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	s.Advanced = nil
	without, err := EncodeBundle([]Settings{s})
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	if withDefaults != without {
		t.Fatalf("default advanced values changed the bundle:\n%s\n%s", withDefaults, without)
	}
}

func TestEncodeBundleLinkSingleConfig(t *testing.T) {
	s := bundleTestSetting("single", urlPayloadTestKind)
	link, err := EncodeBundleLink(&s)
	if err != nil {
		t.Fatalf("EncodeBundleLink: %v", err)
	}
	out, err := DecodeBundle(link)
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if len(out) != 1 || out[0].Type != urlPayloadTestKind {
		t.Fatalf("decoded = %+v", out)
	}
	if _, err := EncodeBundleLink(nil); err == nil {
		t.Fatal("EncodeBundleLink(nil) did not fail")
	}
}

func TestValidateClientIdentity(t *testing.T) {
	ok := bundleTestSetting("ok", urlPayloadTestKind)
	if err := ValidateClientIdentity(&ok); err != nil {
		t.Fatalf("ValidateClientIdentity: %v", err)
	}
	missing := ok
	missing.EncryptionPassword = ""
	if err := ValidateClientIdentity(&missing); err == nil {
		t.Fatal("a user without an encryption key passed validation")
	}
}

func TestEncodeBundleLinkAppendsNameFragment(t *testing.T) {
	s := bundleTestSetting("My route", urlPayloadTestKind)
	link, err := EncodeBundleLink(&s)
	if err != nil {
		t.Fatalf("EncodeBundleLink: %v", err)
	}
	if !strings.HasSuffix(link, "#My%20route") {
		t.Fatalf("link = %q, want the escaped name fragment", link)
	}
	if !IsBundle(link) {
		t.Fatalf("IsBundle(%q) = false for a link with a fragment", link)
	}
	out, err := DecodeBundle(link)
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if len(out) != 1 || out[0].Name != "My route" {
		t.Fatalf("decoded = %+v, want the original name", out)
	}
}

func TestBundleFragmentIsIgnoredWhenDecoding(t *testing.T) {
	s := bundleTestSetting("with-name", urlPayloadTestKind)
	link, err := EncodeBundle([]Settings{s})
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}

	junk := link + "#whatever"
	out, err := DecodeBundle(junk)
	if err != nil {
		t.Fatalf("DecodeBundle with a foreign fragment: %v", err)
	}
	if len(out) != 1 || out[0].Name != "with-name" {
		t.Fatalf("decoded = %+v, want the payload name", out)
	}
}

func TestEncodeBundleMultiKeepsNamesInPayload(t *testing.T) {

	in := []Settings{
		bundleTestSetting("first", urlPayloadTestKind),
		bundleTestSetting("second", urlPayloadTestKind),
	}
	link, err := EncodeBundle(in)
	if err != nil {
		t.Fatalf("EncodeBundle: %v", err)
	}
	if strings.Contains(link, "#") {
		t.Fatalf("multi-route bundle = %q, want no fragment", link)
	}
	out, err := DecodeBundle(link)
	if err != nil {
		t.Fatalf("DecodeBundle: %v", err)
	}
	if len(out) != 2 || out[0].Name != "first" || out[1].Name != "second" {
		t.Fatalf("decoded names = %q/%q", out[0].Name, out[1].Name)
	}
}
