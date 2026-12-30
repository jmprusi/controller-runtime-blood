package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net/netip"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
)

func (s WebhookServer) validateService() error {
	if s.ServiceName == "" && s.CAFile == "" {
		return nil
	}
	parts := strings.Split(s.ServiceName, ".")
	if s.CAFile == "" || len(parts) != 3 || parts[2] != "svc" ||
		len(validation.IsDNS1035Label(parts[0])) != 0 || len(validation.IsDNS1123Label(parts[1])) != 0 {
		return fmt.Errorf("expected --webhook-service-name=NAME.NAMESPACE.svc and --webhook-ca-file=PATH together")
	}
	return nil
}

// Keep diagnostics and the default webhook on their existing loopback path.
func (s WebhookServer) bindAddress() (string, error) {
	if err := s.validateService(); err != nil {
		return "", err
	}
	if s.ServiceName == "" {
		addr, err := listenAddress(s.Address)
		if err != nil || addr == "" {
			return "", fmt.Errorf("expected 127.0.0.1:PORT for webhook")
		}
		return addr, nil
	}
	addr, err := netip.ParseAddrPort(s.Address)
	if err != nil || !addr.Addr().Is4() || addr.Port() == 0 || addr.String() != s.Address ||
		addr.Addr().As4()[0] == 0 || addr.Addr().As4()[0] >= 224 {
		return "", fmt.Errorf("expected a canonical unicast IPv4 address and nonzero port for webhook")
	}
	return addr.String(), nil
}

// The projected bundle is the only source of trust. Read it again on
// rotation, validating a complete candidate before making it available.
func (s WebhookServer) verifyService(pair *tls.Certificate) error {
	bundle, err := credentialFile(s.CAFile, 4<<20)
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	for n := 0; ; n++ {
		bundle = bytes.TrimSpace(bundle)
		if n > 0 && len(bundle) == 0 {
			break
		}
		if n == 8 || !bytes.HasPrefix(bundle, []byte("-----BEGIN CERTIFICATE-----")) {
			return fmt.Errorf("invalid webhook CA bundle")
		}
		block, rest := pem.Decode(bundle)
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 ||
			bytes.Count(bundle[:len(bundle)-len(rest)], []byte("-----BEGIN CERTIFICATE-----")) != 1 {
			return fmt.Errorf("invalid webhook CA certificate")
		}
		ca, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !ca.IsCA || ca.KeyUsage != 0 && ca.KeyUsage&x509.KeyUsageCertSign == 0 {
			return fmt.Errorf("invalid webhook CA")
		}
		roots.AddCert(ca)
		bundle = rest
	}
	if len(pair.Certificate) == 0 || len(pair.Certificate) > 8 {
		return fmt.Errorf("invalid webhook chain length")
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil || leaf.IsCA || leaf.KeyUsage != 0 && (leaf.KeyUsage&x509.KeyUsageDigitalSignature == 0 || leaf.KeyUsage&x509.KeyUsageCertSign != 0) {
		return fmt.Errorf("invalid webhook leaf")
	}
	intermediates := x509.NewCertPool()
	child := leaf
	for _, der := range pair.Certificate[1:] {
		cert, err := x509.ParseCertificate(der)
		if err != nil || child.CheckSignatureFrom(cert) != nil {
			return fmt.Errorf("invalid webhook chain")
		}
		intermediates.AddCert(cert)
		child = cert
	}
	_, err = leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates, DNSName: s.ServiceName})
	return err
}
