//go:build envtest || stream

package integration

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"testing"
	"time"
)

func checkAPI(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type rotationLeaf struct {
	der, cert, key []byte
}

// Trust just this test's issuer. Every replacement has a different private
// key and serial. Default to the loopback IP. The proxy fixture instead
// needs a DNS-only leaf to prove the client honors tls-server-name.
func rotationIssuer(t *testing.T, dnsNames ...string) ([]byte, func(*testing.T) rotationLeaf) {
	t.Helper()
	return issueTLSFixture(t, x509.ExtKeyUsageServerAuth, dnsNames...)
}

func issueTLSFixture(t *testing.T, usage x509.ExtKeyUsage, dnsNames ...string) ([]byte, func(*testing.T) rotationLeaf) {
	t.Helper()
	newKey := func(t *testing.T) *ecdsa.PrivateKey {
		t.Helper()
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		checkAPI(t, err)
		return key
	}
	issuer := newKey(t)
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Temporary webhook test CA"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	root, err := x509.CreateCertificate(rand.Reader, ca, ca, &issuer.PublicKey, issuer)
	checkAPI(t, err)
	serial := int64(1)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: root}), func(t *testing.T) rotationLeaf {
		t.Helper()
		serial++
		key := newKey(t)
		cert := &x509.Certificate{
			SerialNumber: big.NewInt(serial), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
			DNSNames: dnsNames, KeyUsage: x509.KeyUsageDigitalSignature,
			ExtKeyUsage: []x509.ExtKeyUsage{usage},
		}
		if usage == x509.ExtKeyUsageClientAuth {
			cert.Subject = pkix.Name{CommonName: "admission-test-apiserver"}
		} else if len(dnsNames) == 0 {
			cert.IPAddresses = []net.IP{net.IPv4(127, 0, 0, 1)}
		}
		der, err := x509.CreateCertificate(rand.Reader, cert, ca, &key.PublicKey, issuer)
		checkAPI(t, err)
		encoded, err := x509.MarshalPKCS8PrivateKey(key)
		checkAPI(t, err)
		return rotationLeaf{
			der:  der,
			cert: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
			key:  pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: encoded}),
		}
	}
}
