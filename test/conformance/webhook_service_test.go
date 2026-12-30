package conformance

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Issue multiple leaves from a temporary CA so a reload can fail for
// precisely one reason, without changing unrelated trust material.
type serviceCA struct {
	root  *x509.Certificate
	key   *ecdsa.PrivateKey
	roots *x509.CertPool
	path  string
}
type servicePair struct {
	cert, key string
	der       []byte
}

func serviceKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return k
}
func servicePEM(t *testing.T, typ string, der []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fixture.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}
func newServiceCA(t *testing.T, name string) serviceCA {
	t.Helper()
	k := serviceKey(t)
	now := time.Now()
	root := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: name}, NotBefore: now.Add(-4 * time.Hour), NotAfter: now.Add(4 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, root, root, &k.PublicKey, k)
	if err != nil {
		t.Fatal(err)
	}
	root, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(root)
	return serviceCA{root, k, pool, servicePEM(t, "CERTIFICATE", der)}
}
func (ca serviceCA) issue(t *testing.T, serial int64, offset time.Duration, names ...string) servicePair {
	t.Helper()
	key := serviceKey(t)
	now := time.Now().Add(offset)
	leaf := &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: "webhook"},
		DNSNames: names, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, leaf, ca.root, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return servicePair{servicePEM(t, "CERTIFICATE", der), servicePEM(t, "PRIVATE KEY", private), der}
}

func startServiceWebhook(t *testing.T, mode string, p servicePair, options ...string) (*reconcileAPI, string) {
	t.Helper()
	binary := clientBinary(t)
	a := &reconcileAPI{}
	l := loopback(t)
	address := l.Addr().String()
	l.Close()
	a.queueAPI = startScripted(t, binary, func(s *httptest.Server) []string {
		s.Start()
		port := strings.TrimPrefix(s.URL, "http://127.0.0.1:")
		args := []string{"webhook", address}
		switch mode {
		case "manager":
			args = []string{mode, port, devController, "--watch", "--webhook-bind-address=" + address}
		case "operator":
			args = []string{mode, port, "dev", "--watch", "--webhook-bind-address=" + address}
		}
		args = append(args, "--tls-cert-file="+p.cert, "--tls-key-file="+p.key)
		return append(args, options...)
	})
	return a, address
}

func TestWebhookService(t *testing.T) {
	const (
		service     = "greeting.2-dev.svc"
		other       = "other.2-dev.svc"
		serviceFlag = "--webhook-service-name="
		caFlag      = "--webhook-ca-file="
	)
	ca, next := newServiceCA(t, "service issuer"), newServiceCA(t, "new issuer")
	// Both names and the loopback IP are in the leaf SAN. Failed handshakes
	// on "other" must therefore come from server-side SNI selection.
	pair := ca.issue(t, 2, 0, service, other, "3greeting.2-dev.svc")
	wrong := ca.issue(t, 3, 0, other)
	expired := ca.issue(t, 4, -2*time.Hour, service)
	future := ca.issue(t, 5, 2*time.Hour, service)
	alternate := next.issue(t, 2, 0, service)
	config := func(c serviceCA, name string) *tls.Config {
		return &tls.Config{RootCAs: c.roots, ServerName: name, MinVersion: tls.VersionTLS13}
	}
	connect := func(t *testing.T, address, name string, c serviceCA, want servicePair) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for {
			raw, err := net.DialTimeout("tcp", address, time.Second)
			if err != nil {
				if time.Now().After(deadline) {
					t.Fatal(err)
				}
				time.Sleep(10 * time.Millisecond)
				continue
			}
			conn := tls.Client(raw, config(c, name))
			defer conn.Close()
			conn.SetDeadline(time.Now().Add(2 * time.Second))
			if err := conn.Handshake(); err != nil {
				t.Fatalf("TLS serverName %q: %v", name, err)
			}
			if !bytes.Equal(conn.ConnectionState().PeerCertificates[0].Raw, want.der) {
				t.Fatalf("unexpected leaf for %q", name)
			}
			return
		}
	}
	for _, mode := range []string{"webhook", "manager", "operator"} {
		t.Run(mode, func(t *testing.T) {
			a, addr := startServiceWebhook(t, mode, pair, serviceFlag+service, caFlag+ca.path)
			var held []request
			if mode != "webhook" {
				held = append(held, a.expect("GET", "/apis/lab.example/v1", nil))
			}
			connect(t, addr, service, ca, pair)
			connect(t, addr, strings.ToUpper(service), ca, pair)
			// Go omits the SNI extension for IP identities, but still verifies
			// the leaf against the loopback IP and the private root.
			connect(t, addr, "127.0.0.1", ca, pair)
			if conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", addr, config(ca, other)); err == nil {
				conn.Close()
				t.Fatal("accepted a different service identity")
			}
			tlsConfig := config(ca, service)
			w := webhook{addr, tlsConfig, &http.Client{Transport: &http.Transport{TLSClientConfig: tlsConfig, DisableKeepAlives: true}, Timeout: 3 * time.Second}}
			w.checkReviews(t)
			stopManager(a, syscall.SIGTERM, held...)
			w.checkClosed(t)
		})
	}
	t.Run("wildcard-certificate", func(t *testing.T) {
		wildcard := ca.issue(t, 6, 0, "*.2-dev.svc")
		a, addr := startServiceWebhook(t, "webhook", wildcard, serviceFlag+service, caFlag+ca.path)
		connect(t, addr, service, ca, wildcard)
		stopManager(a, syscall.SIGTERM)
	})
	t.Run("reload", func(t *testing.T) {
		dir := t.TempDir()
		replace := func(file, source string) {
			t.Helper()
			data, err := os.ReadFile(source)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(file+".next", data, 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(file+".next", file); err != nil {
				t.Fatal(err)
			}
		}
		files := servicePair{cert: filepath.Join(dir, "leaf"), key: filepath.Join(dir, "key")}
		trust := filepath.Join(dir, "ca")
		replace(trust, ca.path)
		install := func(p servicePair) { replace(files.cert, p.cert); replace(files.key, p.key) }
		install(pair)
		a, addr := startServiceWebhook(t, "webhook", files, serviceFlag+service, caFlag+trust, "--tls-reload-ms=50")
		connect(t, addr, service, ca, pair)
		check := func(c serviceCA, p servicePair) {
			t.Helper()
			time.Sleep(90 * time.Millisecond)
			connect(t, addr, service, c, p)
		}
		renewed := ca.issue(t, 7, 0, service)
		install(renewed)
		check(ca, renewed)
		for _, invalid := range []servicePair{expired, future, wrong, alternate} {
			install(invalid)
			check(ca, renewed)
		}
		// The pending replacement chain becomes usable only when its new CA
		// is published. There is no second edit to the cert or key files.
		replace(trust, next.path)
		check(next, alternate)
		stopManager(a, syscall.SIGTERM)
	})
	for name, p := range map[string]servicePair{"expired": expired, "future": future, "wrong-dns": wrong, "untrusted": alternate} {
		t.Run("reject-"+name, func(t *testing.T) {
			a, _ := startServiceWebhook(t, "operator", p, serviceFlag+service, caFlag+ca.path)
			a.finish(true)
		})
	}
	for name, s := range map[string]string{
		"uppercase": "GREETING.2-dev.svc", "numeric-service": "3greeting.2-dev.svc", "empty-ns": "greeting..svc",
		"qualified": service + ".cluster.local", "wildcard": "*.2-dev.svc", "invalid-ns": "greeting.d_ev.svc", "ip": "127.0.0.1",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			a, _ := startServiceWebhook(t, "manager", pair, serviceFlag+s, caFlag+ca.path)
			a.finish(true)
		})
	}
	for name, options := range map[string][]string{
		"missing-ca": {serviceFlag + service}, "missing-name": {caFlag + ca.path},
		"duplicate-ca":   {serviceFlag + service, caFlag + ca.path, caFlag + ca.path},
		"duplicate-name": {serviceFlag + service, caFlag + ca.path, serviceFlag + service},
		"empty-name":     {serviceFlag, caFlag + ca.path}, "empty-ca": {serviceFlag + service, caFlag},
		"leaf-trust": {serviceFlag + service, caFlag + pair.cert}, "missing-file": {serviceFlag + service, caFlag + filepath.Join(t.TempDir(), "absent")},
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			a, _ := startServiceWebhook(t, "manager", pair, options...)
			a.finish(true)
		})
	}
}
