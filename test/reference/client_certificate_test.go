package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func certificateFixture(t *testing.T, certFile, keyFile string) func(string) {
	t.Helper()
	return func(org string) {
		t.Helper()
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		template := &x509.Certificate{Subject: pkix.Name{CommonName: "operator", Organization: []string{org}}, SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
		cert, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
		if err != nil {
			t.Fatal(err)
		}
		der, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert}), 0600); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestClientIdentityBoundToInitialConfiguration(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "client.crt"), filepath.Join(dir, "client.key")
	newPair := certificateFixture(t, certFile, keyFile)
	opts := RunOptions{ClientCertFile: certFile, ClientKeyFile: keyFile, CAFile: certFile}
	resolve := func() connectionConfig {
		config, err := opts.connection("https://example.test")
		if err != nil {
			t.Fatal(err)
		}
		return config
	}
	key := func(config connectionConfig) sourceKey {
		api, err := newConfiguredClient(config)
		if err != nil {
			t.Fatal(err)
		}
		defer api.http.CloseIdleConnections()
		return (Manager{}).keyFor(&Binding{api: api, resource: Resource{"v1", "Pod", "dev"}}, 0)
	}
	newPair("team")
	initial := resolve()
	oldKey := key(initial)
	newPair("team")
	if key(initial).clientIdentity != oldKey.clientIdentity {
		t.Fatal("opening a new client unexpectedly reloaded its identity")
	}
	if key(resolve()).clientIdentity == oldKey.clientIdentity {
		t.Fatal("a replacement identity reused the old source key")
	}
	pinned := key(resolve())
	opts.ReloadClientCertificate = true
	rotating := resolve()
	id := rotating.identity
	if id.certificate.PrivateKey != nil || key(rotating) == pinned {
		t.Fatal("reload retained obsolete key or shared pinned source")
	}
	for i, current := range []string{certFile, keyFile} {
		alias := filepath.Join(dir, filepath.Base(current)+".alias")
		if err := os.Link(current, alias); err != nil {
			t.Fatal(err)
		}
		alt := opts
		if i == 0 {
			alt.ClientCertFile = alias
		} else {
			alt.ClientKeyFile = alias
		}
		config, err := alt.connection("https://example.test")
		if err != nil || key(config) == key(rotating) {
			t.Fatalf("unrelated credential path shared: %v", err)
		}
	}
	newPair("team")
	if current, err := id.current(); err != nil || current.fingerprint == id.fingerprint {
		t.Fatal("failed to reload matching subject")
	}
	newPair("privileged-team")
	if _, err := id.current(); err != errIdentity {
		t.Fatal("same CN with different organization accepted")
	}
	if err := os.Remove(keyFile); err != nil {
		t.Fatal(err)
	}
	if _, err := id.current(); err != errIdentity {
		t.Fatal("missing replacement key accepted")
	}
	opts.TokenFile = certFile
	if _, err := opts.connection("https://example.test"); err == nil {
		t.Fatal("mixed token+certificate accepted")
	}
}
