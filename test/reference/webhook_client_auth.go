package main

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"slices"
	"time"
)

var (
	errWebhookRoots = errors.New("invalid webhook client CA bundle")
	errWebhookPeer  = errors.New("webhook client authentication failed")
)

// Parse every block. In particular, never accept a partially valid trust
// configuration by silently ignoring a malformed root.
func webhookClientRoots(data []byte, now time.Time) (*x509.CertPool, error) {
	if len(data) == 0 || len(data) > maxIdentityFile {
		return nil, errWebhookRoots
	}
	roots := x509.NewCertPool()
	seen := make(map[string]bool)
	for len(data) > 0 {
		block, rest := identityBlock(data)
		if block == nil || block.Type != "CERTIFICATE" || len(seen) == 8 || seen[string(block.Bytes)] {
			return nil, errWebhookRoots
		}
		root, err := x509.ParseCertificate(block.Bytes)
		if err != nil || !root.IsCA || !root.BasicConstraintsValid || !validClientUsage(root, false) ||
			len(root.UnhandledCriticalExtensions) > 0 || now.Before(root.NotBefore) || now.After(root.NotAfter) {
			return nil, errWebhookRoots
		}
		roots.AddCert(root)
		seen[string(block.Bytes)] = true
		data = rest
	}
	return roots, nil
}

func webhookClientKey(cert *x509.Certificate) bool {
	switch key := cert.PublicKey.(type) {
	case *ecdsa.PublicKey:
		return key.Curve == elliptic.P256() || key.Curve == elliptic.P384()
	case ed25519.PublicKey:
		return true
	case *rsa.PublicKey:
		return key.N.BitLen() >= 2048 && key.N.BitLen() <= 4096
	}
	return false
}

func verifyWebhookClient(roots *x509.CertPool, certs []*x509.Certificate) error {
	if roots == nil || len(certs) == 0 || len(certs) > 8 {
		return errWebhookPeer
	}
	leaf := certs[0]
	if !validClientUsage(leaf, true) || !slices.Contains(leaf.ExtKeyUsage, x509.ExtKeyUsageClientAuth) || !webhookClientKey(leaf) {
		return errWebhookPeer
	}
	intermediates := x509.NewCertPool()
	size := 8
	for i, cert := range certs {
		size += 5 + len(cert.Raw)
		if size > 65536 {
			return errWebhookPeer
		}
		if i > 0 {
			intermediates.AddCert(cert)
		}
	}
	chains, err := leaf.Verify(x509.VerifyOptions{
		Roots: roots, Intermediates: intermediates,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
	if err != nil {
		return errWebhookPeer
	}
	for _, chain := range chains {
		if len(chain) > 1 && !slices.ContainsFunc(chain[1:], func(c *x509.Certificate) bool { return !validClientUsage(c, false) }) {
			return nil
		}
	}
	return errWebhookPeer
}

func (s WebhookServer) requireWebhookClient(config *tls.Config) error {
	if s.ClientCAFile == "" {
		return nil
	}
	data, err := credentialFile(s.ClientCAFile, maxIdentityFile)
	if err != nil {
		return errWebhookRoots
	}
	roots, err := webhookClientRoots(data, time.Now())
	if err != nil {
		return err
	}
	// Require a fresh CertificateVerify and Finished on every connection.
	// Keep ClientCAs nil so CertificateRequest reveals no root names.
	// VerifyConnection checks the path exclusively against the pinned pool.
	config.SessionTicketsDisabled = true
	config.ClientAuth = tls.RequireAnyClientCert
	config.VerifyConnection = func(state tls.ConnectionState) error {
		return verifyWebhookClient(roots, state.PeerCertificates)
	}
	return nil
}
