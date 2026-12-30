package conformance

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"io"
	"mime"
	"net"
	"net/http"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestMetricsTLS(t *testing.T) {
	binary := clientBinary(t)
	const (
		cert      = " --metrics-tls-cert-file="
		key       = " --metrics-tls-key-file="
		ca        = " --metrics-client-ca-file="
		reload    = " --metrics-tls-reload-ms="
		discovery = "/apis/lab.example/v1"
	)
	server := newServiceCA(t, "metrics-server")
	client := newServiceCA(t, "authorized-reader")
	other := newServiceCA(t, "other-reader")
	pair := server.issue(t, 2, 0)
	trust := func(id testIdentity) *tls.Config {
		t.Helper()
		cfg := &tls.Config{RootCAs: server.roots, MinVersion: tls.VersionTLS13}
		if id.chain != nil {
			identity, err := tls.X509KeyPair(id.chain, id.key)
			if err != nil {
				t.Fatal(err)
			}
			cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &identity, nil }
		}
		return cfg
	}
	rootOnly := trust(testIdentity{})
	good := trust(issueClientIdentity(t, client, serviceKey(t), "PRIVATE KEY", nil))
	foreign := trust(issueClientIdentity(t, other, serviceKey(t), "PRIVATE KEY", nil))
	wrongUsage := trust(issueClientIdentity(t, client, serviceKey(t), "PRIVATE KEY", func(c *x509.Certificate) { c.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth} }))
	start := func(t *testing.T, mode string, p servicePair, extra string) (*reconcileAPI, string, string) {
		t.Helper()
		m, h := loopback(t), loopback(t)
		metrics, health := m.Addr().String(), h.Addr().String()
		m.Close()
		h.Close()
		args := devController
		if mode == "operator" {
			args = "dev"
		}
		flags := " --watch " + metricsFlag + metrics + " " + probeFlag + health + cert + p.cert + key + p.key + extra
		return startRuntime(t, binary, mode, args+flags, false), metrics, health
	}
	// Expect a TLS response only for authorized clients. In TLS 1.3 the
	// client may not see a handshake rejection until the first read.
	requestTLS := func(t *testing.T, addr string, cfg *tls.Config, method, path string, code int, expected servicePair) metricsResponse {
		t.Helper()
		c := http.Client{
			Transport:     &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true},
			Timeout:       3 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
		req, err := http.NewRequestWithContext(t.Context(), method, "https://"+addr+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := c.Do(req)
		if err != nil {
			if code == 0 && !os.IsTimeout(err) {
				return metricsResponse{}
			}
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != code || res.TLS == nil || res.TLS.Version != tls.VersionTLS13 || !bytes.Equal(res.TLS.PeerCertificates[0].Raw, expected.der) {
			t.Fatalf("%s %s: unexpected TLS identity, version or HTTP status %s (wanted %d)", method, path, res.Status, code)
		}
		body, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
		if err != nil {
			t.Fatal(err)
		}
		if code == 200 {
			if route, _, _ := strings.Cut(path, "?"); route != "/metrics" {
				checkMetricsInfo(t, route, res.Header, body)
				return metricsResponse{body: body}
			}
			media, params, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
			if err != nil || media != "text/plain" || params["version"] != "0.0.4" {
				t.Fatalf("metrics media %q", res.Header.Get("Content-Type"))
			}
		}
		return metricsResponse{body: body}
	}
	scrape := func(t *testing.T, addr string, cfg *tls.Config, expected servicePair, name string, active float64) {
		t.Helper()
		body := requestTLS(t, addr, cfg, "GET", "/metrics", 200, expected)
		body.parse(t, map[string]runtimeCounts{name: {workers: 1, active: active}}, true)
	}
	reject := func(t *testing.T, addr string, cfg *tls.Config) {
		t.Helper()
		requestTLS(t, addr, cfg, "GET", "/metrics", 0, servicePair{})
	}
	t.Run("manager-isolated-listeners", func(t *testing.T) {
		a, addr, probes := start(t, "manager", pair, "")
		held := a.expect("GET", discovery, nil)
		scrape(t, addr, rootOnly, pair, "dev-sync", 0)
		checkProbe(t, probes, "GET", "/healthz", 200)
		checkProbe(t, probes, "GET", "/readyz", 503)
		checkProbe(t, probes, "GET", "/metrics", 404)
		requestTLS(t, addr, rootOnly, "GET", "/metrics?query=1", 200, pair)
		requestTLS(t, addr, rootOnly, "GET", "/healthz", 404, pair)
		requestTLS(t, addr, rootOnly, "POST", "/metrics", 405, pair)
		old := rootOnly.Clone()
		old.MinVersion, old.MaxVersion = tls.VersionTLS12, tls.VersionTLS12
		reject(t, addr, old)
		plain := http.Client{
			Timeout:       2 * time.Second,
			Transport:     &http.Transport{DisableKeepAlives: true},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
		if res, err := plain.Get("http://" + addr + "/metrics"); err == nil {
			defer res.Body.Close()
			b, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
			if err != nil || res.StatusCode != 400 || bytes.Contains(b, []byte("mirror_")) {
				t.Fatalf("plaintext on TLS port: %s %v", res.Status, err)
			}
		} else if os.IsTimeout(err) {
			t.Fatalf("plaintext request timed out: %v", err)
		}
		io.WriteString(held.ResponseWriter, groupDiscovery)
		close(held.done)
		a.root = people
		stream := a.leaderWatch()
		checkProbe(t, probes, "GET", "/readyz", 200)
		stream.sendEvent("ADDED", repairTarget("dev"))
		worker := a.get("kai")
		scrape(t, addr, rootOnly, pair, "dev-sync", 1)
		pending, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer pending.Close()
		scrape(t, addr, rootOnly, pair, "dev-sync", 1)
		stopManager(a, syscall.SIGTERM, stream, worker)
		webhook{address: addr}.checkClosed(t, pending)
	})
	t.Run("operator-client-auth", func(t *testing.T) {
		a, addr, probes := start(t, "operator", pair, ca+client.path)
		held := a.expect("GET", discovery, nil)
		for _, cfg := range []*tls.Config{rootOnly, foreign, wrongUsage} {
			reject(t, addr, cfg)
		}
		scrape(t, addr, good, pair, "greetings", 0)
		checkProbe(t, probes, "GET", "/healthz", 200)
		stopManager(a, syscall.SIGTERM, held)
	})
	t.Run("extra-handler-client-auth", func(t *testing.T) {
		const path = "/debug/info"
		a, addr, probes := start(t, "operator", pair, ca+client.path+" "+metricsInfoFlag+path)
		held := a.expect("GET", discovery, nil)
		for _, cfg := range []*tls.Config{rootOnly, foreign, wrongUsage} {
			requestTLS(t, addr, cfg, "GET", path, 0, servicePair{})
		}
		requestTLS(t, addr, good, "GET", path+"?verbose", 200, pair)
		requestTLS(t, addr, good, "POST", path, 405, pair)
		checkProbe(t, probes, "GET", path, 404)
		scrape(t, addr, good, pair, "greetings", 0)
		stopManager(a, syscall.SIGTERM, held)
	})
	replace := func(t *testing.T, file, from string) {
		t.Helper()
		b, err := os.ReadFile(from)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file+".new", b, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(file+".new", file); err != nil {
			t.Fatal(err)
		}
	}
	for _, mode := range []string{"reload", "pinned"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			// A scraper reusing a session cache must observe a rotated certificate
			// on the next new connection once the refresh interval has elapsed.
			scraper := good.Clone()
			scraper.ClientSessionCache = tls.NewLRUClientSessionCache(1)
			first := server.issue(t, 3, 0)
			next := server.issue(t, 4, 0)
			pinned := t.TempDir() + "/client.pem"
			replace(t, pinned, client.path)
			options := ca + pinned
			if mode == "reload" {
				options += reload + "40"
			}
			a, addr, _ := start(t, "manager", first, options)
			held := a.expect("GET", discovery, nil)
			scrape(t, addr, scraper, first, "dev-sync", 0)
			replace(t, pinned, other.path)
			replace(t, first.cert, next.cert)
			time.Sleep(90 * time.Millisecond)
			scrape(t, addr, scraper, first, "dev-sync", 0)
			replace(t, first.key, next.key)
			time.Sleep(90 * time.Millisecond)
			want := first
			if mode == "reload" {
				want = next
			}
			scrape(t, addr, scraper, want, "dev-sync", 0)
			reject(t, addr, foreign)
			replace(t, first.cert, pair.key)
			time.Sleep(90 * time.Millisecond)
			scrape(t, addr, scraper, want, "dev-sync", 0)
			stopManager(a, syscall.SIGTERM, held)
		})
	}
	slot := loopback(t)
	addr := slot.Addr().String()
	slot.Close()
	bind := " " + metricsFlag + addr
	both := cert + pair.cert + key + pair.key
	otherPair := server.issue(t, 8, 0)
	for name, flags := range map[string]string{
		"missing-address":  both,
		"disabled-address": " " + metricsFlag + "0" + both,
		"shared-address":   bind + " " + probeFlag + addr + both,
		"zero-port":        " " + metricsFlag + "127.0.0.1:0" + both,
		"no-key":           bind + cert + pair.cert,
		"no-cert":          bind + key + pair.key,
		"no-pair":          bind + ca + client.path,
		"no-pair-reload":   bind + reload + "100",
		"duplicate-cert":   bind + both + cert + pair.cert,
		"duplicate-key":    bind + both + key + pair.key,
		"duplicate-ca":     bind + both + ca + client.path + ca + client.path,
		"wrong-key":        bind + cert + pair.cert + key + otherPair.key,
		"bad-ca":           bind + both + ca + pair.cert,
		"empty-ca":         bind + both + ca,
		"bad-pem":          bind + cert + pair.key + key + pair.key,
		"duplicate-reload": bind + both + reload + "100" + reload + "100",
		"reload-zero":      bind + both + reload + "0",
		"reload-overflow":  bind + both + reload + "86400001",
		"reload-signed":    bind + both + reload + "+100",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			a := startRuntime(t, binary, "manager", devController+" --watch"+flags, false)
			a.finish(true)
			if strings.Contains(string(a.output), "PRIVATE KEY-----") {
				t.Fatal("private key in diagnostics")
			}
		})
	}
	t.Run("requests-remains-plaintext-only", func(t *testing.T) {
		startRuntime(t, binary, "requests", personVersion+" Person dev --watch"+bind+both, false).finish(true)
	})
}
