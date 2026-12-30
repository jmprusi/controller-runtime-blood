package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWebhookClientCAIsolation(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	issue := func(template, issuer *x509.Certificate) *x509.Certificate {
		t.Helper()
		template.NotBefore, template.NotAfter = now.Add(-time.Hour), now.Add(time.Hour)
		der, err := x509.CreateCertificate(rand.Reader, template, issuer, key.Public(), key)
		if err != nil {
			t.Fatal(err)
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		return cert
	}
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "webhook test CA"}, BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign}
	ca = issue(ca, ca)
	file := filepath.Join(t.TempDir(), "clients.pem")
	if err := os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := &tls.Config{}
	server := WebhookServer{ClientCAFile: file}
	if err := server.requireWebhookClient(cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.ClientAuth != tls.RequireAnyClientCert || !cfg.SessionTicketsDisabled || cfg.ClientCAs != nil || cfg.VerifyConnection == nil {
		t.Fatal("expected mandatory client auth without session resumption or published CA names")
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "webhook client"}, KeyUsage: x509.KeyUsageDigitalSignature}
	verify := func(c *x509.Certificate) error {
		return cfg.VerifyConnection(tls.ConnectionState{PeerCertificates: []*x509.Certificate{c}})
	}
	if verify(issue(leaf, ca)) != errWebhookPeer {
		t.Fatal("accepted a leaf without explicit clientAuth")
	}
	leaf.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	if err := verify(issue(leaf, ca)); err != nil {
		t.Fatal(err)
	}
	if server.requireWebhookClient(&tls.Config{}) != errWebhookRoots {
		t.Fatal("missing client roots accepted on restart")
	}
}
