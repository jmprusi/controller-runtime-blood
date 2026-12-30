package conformance

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// In TLS 1.3 the client may finish its handshake before learning that its
// certificate was rejected. Require a prompt close with no HTTP bytes.
func (w webhook) rejectClient(t *testing.T) {
	t.Helper()
	raw, err := net.DialTimeout("tcp", w.address, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c := tls.Client(raw, w.config)
	defer c.Close()
	if err := c.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	body := webhookJSON(t, reviewEnvelope(validatePath, admissionRequest("CREATE", greeting("kai", "1", "private-review-canary"))))
	req, err := http.NewRequest("POST", "https://"+w.address+validatePath, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if err = req.Write(c); err == nil {
		var b [256]byte
		var n int
		n, err = c.Read(b[:])
		if n != 0 || err == nil {
			t.Fatalf("untrusted client received data: %q", b[:n])
		}
	}
	if e, ok := err.(net.Error); ok && e.Timeout() {
		t.Fatal("untrusted client left waiting")
	}
	if len(c.ConnectionState().VerifiedChains) == 0 {
		t.Fatalf("TLS failed before server identity was checked: %v", err)
	}
}

func TestWebhookClientAuth(t *testing.T) {
	const (
		caFlag  = "--webhook-client-ca-file="
		service = "greeting.dev.svc"
	)
	server := newServiceCA(t, "server-ca")
	client := newServiceCA(t, "first-client-ca")
	second := newServiceCA(t, "second-client-ca")
	untrusted := newServiceCA(t, "foreign-ca")
	pair := server.issue(t, 2, 0, service)
	serviceOpts := []string{"--webhook-service-name=" + service, "--webhook-ca-file=" + server.path}
	write := func(data []byte) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "roots.pem")
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	read := func(path string) []byte {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	trust := write(append(read(client.path), read(second.path)...))
	issue := func(ca serviceCA, signer crypto.Signer, change func(*x509.Certificate)) testIdentity {
		return issueClientIdentity(t, ca, signer, "PRIVATE KEY", func(c *x509.Certificate) {
			c.Subject.CommonName = "client-identity-canary"
			if change != nil {
				change(c)
			}
		})
	}
	good := issue(client, serviceKey(t), nil)
	bad := issue(untrusted, serviceKey(t), nil)
	peer := func(t *testing.T, addr, name string, identity testIdentity) webhook {
		t.Helper()
		config := &tls.Config{RootCAs: server.roots, ServerName: name, MinVersion: tls.VersionTLS13}
		if identity.chain != nil {
			cert, err := tls.X509KeyPair(identity.chain, identity.key)
			if err != nil {
				t.Fatal(err)
			}
			// Present the selected test chain even when it isn't trusted.
			config.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &cert, nil }
		}
		return webhook{addr, config, &http.Client{Transport: &http.Transport{TLSClientConfig: config, DisableKeepAlives: true}, Timeout: 3 * time.Second}}
	}
	ready := func(t *testing.T, addr string) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for {
			c, err := net.DialTimeout("tcp", addr, time.Second)
			if err == nil {
				c.Close()
				return
			}
			if time.Now().After(deadline) {
				t.Fatal(err)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	checkOutput := func(t *testing.T, a *reconcileAPI) {
		t.Helper()
		for _, marker := range []string{"client-identity-canary", "private-review-canary", "PRIVATE KEY", "BEGIN CERTIFICATE", "ca-file-canary"} {
			if bytes.Contains(a.output, []byte(marker)) {
				t.Fatal("sensitive input echoed to process output")
			}
		}
	}
	for _, mode := range []string{"webhook", "manager", "operator"} {
		t.Run(mode, func(t *testing.T) {
			name := "127.0.0.1"
			flags := []string{caFlag + trust}
			if mode != "operator" {
				name = service
				flags = append(flags, serviceOpts...)
			}
			a, addr := startServiceWebhook(t, mode, pair, flags...)
			var held []request
			if mode != "webhook" {
				held = append(held, a.expect("GET", "/apis/lab.example/v1", nil))
			}
			ready(t, addr)
			w := peer(t, addr, name, good)
			w.checkReviews(t)
			peer(t, addr, name, testIdentity{}).rejectClient(t)
			peer(t, addr, name, bad).rejectClient(t)
			// A valid clientAuth cert from the service's own issuer must not
			// inherit trust from the independent service-name verification.
			peer(t, addr, name, issue(server, serviceKey(t), nil)).rejectClient(t)
			peer(t, addr, name, issue(second, serviceKey(t), nil)).checkReviews(t)
			stopManager(a, syscall.SIGTERM, held...)
			w.checkClosed(t)
			checkOutput(t, a)
		})
	}
	t.Run("identities", func(t *testing.T) {
		a, addr := startServiceWebhook(t, "webhook", pair, caFlag+client.path)
		ready(t, addr)
		local := func(t *testing.T, id testIdentity) webhook { return peer(t, addr, "127.0.0.1", id) }
		local(t, good).checkReviews(t)
		for name, change := range map[string]func(*x509.Certificate){
			"expired":     func(c *x509.Certificate) { c.NotAfter = time.Now().Add(-time.Minute) },
			"future":      func(c *x509.Certificate) { c.NotBefore = time.Now().Add(time.Minute) },
			"server-eku":  func(c *x509.Certificate) { c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth} },
			"missing-eku": func(c *x509.Certificate) { c.ExtKeyUsage = nil },
			"any-eku":     func(c *x509.Certificate) { c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageAny} },
			"not-signing": func(c *x509.Certificate) { c.KeyUsage = x509.KeyUsageKeyEncipherment },
			"ca-leaf":     func(c *x509.Certificate) { c.IsCA = true; c.KeyUsage |= x509.KeyUsageCertSign },
		} {
			t.Run(name, func(t *testing.T) { local(t, issue(client, serviceKey(t), change)).rejectClient(t) })
		}
		for _, wrongUsage := range []bool{false, true} {
			key := serviceKey(t)
			intermediate := issue(client, key, func(c *x509.Certificate) {
				c.Subject.CommonName = "intermediate"
				c.IsCA = true
				c.KeyUsage = x509.KeyUsageCertSign
				if wrongUsage {
					c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
				}
			})
			ca, err := x509.ParseCertificate(intermediate.leaf)
			if err != nil {
				t.Fatal(err)
			}
			leaf := issue(serviceCA{root: ca, key: key}, serviceKey(t), nil)
			if !wrongUsage {
				t.Run("missing-intermediate", func(t *testing.T) { local(t, leaf).rejectClient(t) })
			}
			leaf.chain = append(leaf.chain, intermediate.chain...)
			if wrongUsage {
				t.Run("wrong-intermediate-eku", func(t *testing.T) { local(t, leaf).rejectClient(t) })
			} else {
				t.Run("intermediate", func(t *testing.T) { local(t, leaf).checkReviews(t) })
			}
		}
		rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			t.Fatal(err)
		}
		ecKey, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		_, edKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		for name, key := range map[string]crypto.Signer{"ed25519": edKey, "rsa": rsaKey, "p384": ecKey} {
			t.Run(name, func(t *testing.T) { local(t, issue(client, key, nil)).checkReviews(t) })
		}
		local(t, good).checkReviews(t)
		stopManager(a, syscall.SIGTERM)
		checkOutput(t, a)
	})
	t.Run("pinned-across-server-reload", func(t *testing.T) {
		clientTrust := write(read(client.path))
		files := servicePair{cert: write(read(pair.cert)), key: write(read(pair.key))}
		a, addr := startServiceWebhook(t, "webhook", files, append(serviceOpts, caFlag+clientTrust, "--tls-reload-ms=50")...)
		ready(t, addr)
		w := peer(t, addr, service, good)
		w.checkReviews(t)
		renewed := server.issue(t, 3, 0, service)
		for dest, src := range map[string]string{clientTrust: untrusted.path, files.cert: renewed.cert, files.key: renewed.key} {
			if err := os.WriteFile(dest, read(src), 0600); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(100 * time.Millisecond)
		w = peer(t, addr, service, good)
		w.config.VerifyConnection = func(state tls.ConnectionState) error {
			if !bytes.Equal(state.PeerCertificates[0].Raw, renewed.der) {
				return fmt.Errorf("old server certificate still in use")
			}
			return nil
		}
		w.checkReviews(t)
		peer(t, addr, service, bad).rejectClient(t)
		peer(t, addr, service, issue(client, serviceKey(t), nil)).checkReviews(t)
		stopManager(a, syscall.SIGTERM)
		checkOutput(t, a)
	})
	t.Run("default-anonymous", func(t *testing.T) {
		a, addr := startServiceWebhook(t, "webhook", pair)
		ready(t, addr)
		peer(t, addr, "127.0.0.1", testIdentity{}).checkReviews(t)
		stopManager(a, syscall.SIGTERM)
	})
	bundle := read(trust)
	for i := 3; i <= 9; i++ {
		bundle = append(bundle, read(newServiceCA(t, fmt.Sprintf("client-%d", i)).path)...)
	}
	for name, args := range map[string][]string{
		"empty-name":           {caFlag},
		"no-value":             {"--webhook-client-ca-file"},
		"duplicate":            {caFlag + client.path, caFlag + second.path},
		"missing-file":         {caFlag + filepath.Join(t.TempDir(), "missing")},
		"empty-file":           {caFlag + write(nil)},
		"bad-pem":              {caFlag + write([]byte("ca-file-canary"))},
		"trailing-content":     {caFlag + write(append(read(client.path), []byte("ca-file-canary")...))},
		"duplicate-ca":         {caFlag + write(bytes.Repeat(read(client.path), 2))},
		"too-many":             {caFlag + write(bundle)},
		"too-large":            {caFlag + write(append(read(client.path), bytes.Repeat([]byte(" "), 1<<20)...))},
		"leaf":                 {caFlag + write(good.chain)},
		"contains-private-key": {caFlag + write(append(read(client.path), good.key...))},
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			a, _ := startServiceWebhook(t, "manager", pair, args...)
			a.finish(true)
			checkOutput(t, a)
		})
	}
	t.Run("without-server", func(t *testing.T) {
		a := startRuntime(t, clientBinary(t), "manager", strings.Join([]string{devController, "--watch", caFlag + client.path}, " "), false)
		a.finish(true)
	})
}
