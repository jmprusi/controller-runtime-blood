package conformance

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Issue a fresh loopback leaf and trust only its private test CA.
func clientChain(t *testing.T, host string) (tls.Certificate, string) {
	t.Helper()
	key := func() *ecdsa.PrivateKey {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	rootKey, leafKey := key(), key()
	now := time.Now()
	root := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Conformance CA"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	rootDER, err := x509.CreateCertificate(rand.Reader, root, root, &rootKey.PublicKey, rootKey)
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "Loopback API"},
		NotBefore: root.NotBefore, NotAfter: root.NotAfter,
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	if ip := net.ParseIP(host); ip != nil {
		leaf.IPAddresses = []net.IP{ip}
	} else {
		leaf.DNSNames = []string{host}
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, root, &leafKey.PublicKey, rootKey)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: rootDER}), 0600); err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{leafDER}, PrivateKey: leafKey}, "--ca-file=" + path
}

func TestClientTLS(t *testing.T) {
	binary := clientBinary(t)
	cert, ca := clientChain(t, "127.0.0.1")
	wrongHost, otherCA := clientChain(t, "127.0.0.2")
	const secret = "local-only.test-token.39"
	tokenFile := func(value string) string {
		path := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(path, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
		return "--token-file=" + path
	}
	token := tokenFile(secret + "\n")
	const (
		named = "lab.example/v1 Person --namespace=dev --name=kai"
		item  = people + "/kai"
	)
	get := clientCase{"get " + named, "", "GET", item, "", 200, stored, ""}
	reject := clientCase{args: get.args}
	for name, tc := range map[string]clientCase{
		"get":       get,
		"create":    {"create lab.example/v1 Person --namespace=dev", person, "POST", people, "application/json", 201, stored, ""},
		"update":    {"update " + named, person, "PUT", item, "application/json", 200, stored, ""},
		"delete":    {"delete " + named, "", "DELETE", item, "", 200, `{"apiVersion":"v1","kind":"Status","status":"Success"}`, ""},
		"watch":     {"watch lab.example/v1 Person --namespace=dev", "", "GET", people + "?watch=true", "", 200, bookmark, ""},
		"redirect":  {"get " + named, "", "GET", item, "", 307, "", "307"},
		"anonymous": get,
		"untrusted": reject, "wrong-host": reject, "missing-ca": reject,
		"empty-token": reject, "token-injection": reject, "plaintext-token": reject, "plaintext-ca": reject,
	} {
		t.Run(name, func(t *testing.T) {
			runClientAt(t, binary, tc, func(h http.Handler) clientEndpoint {
				s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if tc.method == "" {
						t.Error("credentials or trust checks failed to block request")
						w.WriteHeader(403)
						return
					}
					auth := r.Header.Values("Authorization")
					if name == "anonymous" {
						if len(auth) != 0 {
							t.Error("unexpected authorization header")
						}
					} else if len(auth) != 1 || auth[0] != "Bearer "+secret {
						t.Error("incorrect bearer authentication")
					}
					h.ServeHTTP(w, r)
				}))
				t.Cleanup(s.Close)
				s.Config.ErrorLog = log.New(io.Discard, "", 0) // Expected negative handshakes.
				leaf := cert
				flags := []string{ca, token}
				switch name {
				case "anonymous":
					flags = []string{ca}
				case "untrusted":
					flags = []string{otherCA, token}
				case "wrong-host":
					leaf, flags = wrongHost, []string{otherCA, token}
				case "missing-ca":
					flags = []string{token}
				case "empty-token":
					flags = []string{ca, tokenFile(" \n")}
				case "token-injection":
					flags = []string{ca, tokenFile(secret + "\r\nX-Injected: yes")}
				case "plaintext-token", "plaintext-ca":
					if name == "plaintext-ca" {
						flags = []string{ca}
					} else {
						flags = []string{token}
					}
					s.Start()
					return clientEndpoint{strings.TrimPrefix(s.URL, "http://127.0.0.1:"), flags, secret}
				}
				s.TLS = &tls.Config{Certificates: []tls.Certificate{leaf}, MinVersion: tls.VersionTLS13}
				s.StartTLS()
				return clientEndpoint{s.URL, flags, secret}
			})
		})
	}
}
