package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

const policyInfo = `{"runtime":"controller","status":"ok"}`

// Two ordered application checks. A failure from the first check must win
// even on the private handler, where the second check would forbid access.
func fixtureMetricsFilter(*rest.Config, *http.Client) (server.Filter, error) {
	return func(_ logr.Logger, next http.Handler) (http.Handler, error) {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch scrapeToken(r.Header.Values("Authorization")) {
			case "":
				w.WriteHeader(http.StatusUnauthorized)
				return
			case "policy-deny":
				w.WriteHeader(http.StatusForbidden)
				return
			case "policy-error":
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			if r.URL.Path == "/debug/private" {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			next.ServeHTTP(w, r)
		}), nil
	}, nil
}

func TestMetricsPolicyUpstream(t *testing.T) {
	checkMetricsPolicy(t, nil, func(ctx context.Context, address, dir string) func() error {
		info := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, policyInfo)
		})
		s, err := server.NewServer(server.Options{
			BindAddress:    address,
			SecureServing:  true,
			CertDir:        dir,
			FilterProvider: fixtureMetricsFilter,
			ExtraHandlers:  map[string]http.Handler{"/debug/info": info, "/debug/private": info},
			TLSOpts: []func(*tls.Config){func(c *tls.Config) {
				c.MinVersion = tls.VersionTLS13
				c.NextProtos = []string{"http/1.1"}
			}},
		}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		return func() error { return s.Start(ctx) }
	})
}

// Trust only this test's self-signed loopback leaf. Use the same on-disk
// format as the SDK's dedicated metrics listener, without a shared CA.
func policyListener(t *testing.T, dir string) (*http.Client, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		// This is self-signed, so the subject is also the required issuer.
		Subject:      pkix.Name{CommonName: "metrics fixture"},
		SerialNumber: big.NewInt(1), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	cert, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	leaf := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert})
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(leaf) {
		t.Fatal("invalid loopback leaf")
	}
	if err := os.WriteFile(filepath.Join(dir, "tls.crt"), leaf, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "tls.key"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private}), 0600); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return &http.Client{Transport: &http.Transport{
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}, DisableKeepAlives: true,
	}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, address
}

func checkMetricsPolicy(t *testing.T, watching <-chan struct{}, start func(context.Context, string, string) func() error) {
	t.Helper()
	dir := t.TempDir()
	client, address := policyListener(t, dir)
	defer client.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	run := start(ctx, address, dir)
	done := make(chan error, 1)
	go func() { done <- run() }()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("metrics server stopped: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("metrics server did not stop")
		}
	}()
	// The metrics listener may bind before discovery finishes. Allow the
	// managed adapter to reach its watch before testing and stopping it.
	if watching != nil {
		select {
		case <-watching:
		case err := <-done:
			done <- err
			t.Fatal("metrics manager stopped before watch startup")
		case <-ctx.Done():
			t.Fatal("metrics manager did not start its watch")
		}
	}
	const ok = "Bearer fixture-scraper"
	for i, tc := range []struct {
		path string
		code int
		auth []string
	}{
		{"/metrics", 401, nil},
		{"/debug/info", 401, nil},
		{"/debug/private", 401, nil},
		{"/metrics", 401, []string{"Basic dGVzdA=="}},
		{"/metrics", 401, []string{"Bearer"}},
		{"/debug/info", 401, []string{"Bearer fixture-scraper other"}},
		{"/metrics", 401, []string{"Bearer policy-deny,other"}},
		{"/metrics", 401, []string{ok, ok}},
		{"/debug/private", 401, []string{"Bearer policy-error", ok}},
		{"/metrics", 403, []string{"Bearer policy-deny"}},
		{"/metrics", 500, []string{"Bearer policy-error"}},
		{"/debug/info", 500, []string{"Bearer policy-error"}},
		{"/debug/private", 500, []string{"Bearer policy-error"}},
		{"/debug/private", 403, []string{ok}},
		{"/metrics", 200, []string{ok}},
		{"/debug/info", 200, []string{ok}},
		{"/unregistered", 404, []string{"Bearer policy-error"}},
	} {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+address+tc.path+"?verbose&collector=fixture-secret", nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, field := range tc.auth {
			req.Header.Add("Authorization", field)
		}
		resp, err := client.Do(req)
		// The first unauthenticated scrape doubles as the startup barrier.
		for i == 0 && err != nil && ctx.Err() == nil && len(done) == 0 {
			time.Sleep(10 * time.Millisecond)
			resp, err = client.Do(req)
		}
		if err != nil {
			t.Fatalf("case %d: metrics listener unavailable", i)
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		if err != nil || len(body) == 4<<20 || resp.StatusCode != tc.code {
			t.Fatalf("case %d GET %s: got status %d, want %d (response bytes %d)", i, tc.path, resp.StatusCode, tc.code, len(body))
		}
		for _, secret := range []string{"fixture-scraper", "fixture-secret", "policy-deny", "policy-error", "dGVzdA=="} {
			if bytes.Contains(body, []byte(secret)) || bytes.Contains([]byte(resp.Header.Get("WWW-Authenticate")), []byte(secret)) {
				t.Fatalf("case %d: reflected private input", i)
			}
		}
		if tc.code == 200 && tc.path == "/metrics" {
			if !bytes.Contains(body, []byte("# HELP ")) {
				t.Fatal("missing Prometheus output")
			}
		} else if tc.code == 200 {
			if string(body) != policyInfo || resp.Header.Get("Content-Type") != "application/json" {
				t.Fatal("unexpected extra handler response")
			}
		} else if tc.code != 404 && len(body) != 0 {
			t.Fatalf("case %d: authorization error exposed a body", i)
		}
	}
}
