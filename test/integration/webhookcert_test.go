//go:build webhookcert || envtest

package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const labService = "greeting-webhook.greeting-lab.svc"

func runCertTool(t *testing.T, wantSuccess bool, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "../../.build/webhookcert", args...)
	cmd.Env = []string{"PATH="}
	out, err := cmd.CombinedOutput()
	if (err == nil) != wantSuccess || ctx.Err() != nil {
		t.Fatalf("webhookcert success=%t, want %t (exit %v)", err == nil, wantSuccess, err)
	}
	if wantSuccess && len(out) != 0 || bytes.Contains(out, []byte("-----BEGIN")) || len(out) > 256 {
		t.Fatal("unexpected output from webhookcert")
	}
}

func readCertPart(t *testing.T, directory, name string) []byte {
	t.Helper()
	path := filepath.Join(directory, name)
	stat, err := os.Lstat(path)
	if err != nil || !stat.Mode().IsRegular() || stat.Mode().Perm() != 0600 {
		t.Fatalf("expected a private regular file at %s", path)
	}
	raw, err := os.ReadFile(path)
	if err != nil || len(raw) == 0 {
		t.Fatalf("missing output %s: %v", name, err)
	}
	return raw
}

// Verify Blood's locally issued leaf with a second implementation using
// only its new public CA. Neither the system trust store nor network is used.
func issueLabIdentity(t *testing.T, directory string) []byte {
	t.Helper()
	runCertTool(t, true, labService, directory)
	stat, err := os.Lstat(directory)
	if err != nil || !stat.IsDir() || stat.Mode().Perm() != 0700 {
		t.Fatal("expected a new private directory")
	}
	files, err := os.ReadDir(directory)
	if err != nil || len(files) != 3 {
		t.Fatal("expected exactly a CA certificate, a server certificate and the server private key")
	}
	ca := readCertPart(t, directory, "ca.crt")
	cert := readCertPart(t, directory, "tls.crt")
	key := readCertPart(t, directory, "tls.key")
	defer clear(key)
	block, rest := pem.Decode(ca)
	if block == nil || block.Type != "CERTIFICATE" || len(bytes.TrimSpace(rest)) != 0 {
		t.Fatal("expected one public CA certificate")
	}
	issuer, err := x509.ParseCertificate(block.Bytes)
	if err != nil || !issuer.IsCA || issuer.CheckSignatureFrom(issuer) != nil {
		t.Fatalf("invalid issuer: %v", err)
	}
	pair, err := tls.X509KeyPair(cert, key)
	if err != nil || len(pair.Certificate) != 1 {
		t.Fatalf("invalid serving pair: %v", err)
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(issuer)
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: labService}); err != nil {
		t.Fatalf("verify issued serving certificate: %v", err)
	}
	if leaf.IsCA || !slices.Equal(leaf.DNSNames, []string{labService}) || len(leaf.IPAddresses) != 0 ||
		leaf.SerialNumber.Cmp(issuer.SerialNumber) == 0 || bytes.Equal(leaf.RawSubjectPublicKeyInfo, issuer.RawSubjectPublicKeyInfo) ||
		leaf.VerifyHostname("127.0.0.1") == nil || leaf.VerifyHostname("another.greeting-lab.svc") == nil {
		t.Fatal("unexpected service identity")
	}
	for _, issued := range []*x509.Certificate{issuer, leaf} {
		if left := time.Until(issued.NotAfter); left < 23*time.Hour || left > 24*time.Hour+time.Minute {
			t.Fatalf("unexpected demo certificate lifetime %v", left)
		}
	}
	return ca
}

func TestWebhookCertificate(t *testing.T) {
	dir := t.TempDir()
	first := filepath.Join(dir, "one")
	ca := issueLabIdentity(t, first)
	second := filepath.Join(dir, "two")
	alternate := issueLabIdentity(t, second)
	if bytes.Equal(ca, alternate) {
		t.Fatal("reused the same issuer across invocations")
	}
	original := readCertPart(t, first, "tls.key")
	defer clear(original)
	runCertTool(t, false, labService, first)
	link := filepath.Join(dir, "alias")
	if err := os.Symlink(first, link); err != nil {
		t.Fatal(err)
	}
	runCertTool(t, false, labService, link)
	if !bytes.Equal(original, readCertPart(t, first, "tls.key")) {
		t.Fatal("modified an existing identity")
	}
	for _, bad := range []string{"", "127.0.0.1", "*.dev.svc", "web.test", "web.dev.svc.cluster.local", "web.dev.svc:8443",
		"1app.dev.svc", "web.-dev.svc", "web..svc", "UPPER.dev.svc", "web/ns.dev.svc", strings.Repeat("x", 64) + ".dev.svc"} {
		path := filepath.Join(dir, "invalid")
		runCertTool(t, false, bad, path)
		if _, err := os.Lstat(path); !os.IsNotExist(err) {
			t.Fatalf("created output for invalid service %q", bad)
		}
	}
}
