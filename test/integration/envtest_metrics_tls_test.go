//go:build envtest

package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/certwatcher"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// Serve Prometheus alongside a running controller. Observe certificate
// rotation using fresh connections and the real projected-Secret layout.
func TestKubernetesMetricsTLS(t *testing.T) {
	cfg, _ := startControlPlane(t)
	serverCA, issue := rotationIssuer(t)
	clientCA, caller := issueTLSFixture(t, x509.ExtKeyUsageClientAuth)
	_, other := issueTLSFixture(t, x509.ExtKeyUsageClientAuth)
	roots, clients := x509.NewCertPool(), x509.NewCertPool()
	if !roots.AppendCertsFromPEM(serverCA) || !clients.AppendCertsFromPEM(clientCA) {
		t.Fatal("invalid fixture issuers")
	}
	cert := func(leaf rotationLeaf) tls.Certificate {
		t.Helper()
		pair, err := tls.X509KeyPair(leaf.cert, leaf.key)
		checkAPI(t, err)
		return pair
	}
	good, foreign := cert(caller(t)), cert(other(t))
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "metrics-tls-"+binary)
			initial, replacement := issue(t), issue(t)
			dir := t.TempDir()
			for _, name := range []string{"tls.crt", "tls.key"} {
				checkAPI(t, os.Symlink(filepath.Join("..data", name), filepath.Join(dir, name)))
			}
			publishWebhookSecret(t, dir, "v1", initial.cert, initial.key)
			trust := filepath.Join(dir, "client-ca.crt")
			checkAPI(t, os.WriteFile(trust, clientCA, 0600))
			address, unused := metricsListener(t)
			unused.CloseIdleConnections()
			const interval = 50 * time.Millisecond
			crt, key := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
			args := []string{"kubeconfig", c.ns, "--watch", "--conditions", "--workers=4",
				"--metrics-bind-address=" + address, "--metrics-tls-cert-file=" + crt, "--metrics-tls-key-file=" + key,
				"--metrics-client-ca-file=" + trust, fmt.Sprintf("--metrics-tls-reload-ms=%d", interval.Milliseconds())}
			if binary != "greeting" {
				args = append([]string{"operator"}, args...)
			}
			var upstream func(context.Context) error
			controllerName := "greetings"
			if binary == "upstream" {
				controllerName = "greeting"
				watcher, err := certwatcher.New(crt, key)
				checkAPI(t, err)
				watcher.WithWatchInterval(interval)
				upstream = func(ctx context.Context) error {
					opts := manager.Options{
						HealthProbeBindAddress: "0", Cache: cache.Options{DefaultNamespaces: map[string]cache.Config{c.ns: {}}},
						Client: client.Options{Cache: &client.CacheOptions{Unstructured: true}},
						Metrics: metrics.Options{
							BindAddress: address, SecureServing: true,
							TLSOpts: []func(*tls.Config){func(cfg *tls.Config) {
								cfg.MinVersion = tls.VersionTLS13
								cfg.NextProtos = []string{"http/1.1"}
								cfg.GetCertificate = watcher.GetCertificate
								cfg.ClientCAs, cfg.ClientAuth = clients, tls.RequireAndVerifyClientCert
							}},
						}}
					m, err := manager.New(c.cfg, opts)
					if err != nil {
						return err
					}
					if err := m.Add(watcher); err != nil {
						return err
					}
					return startUpstreamGreeting(ctx, m, "")
				}
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.configured(ctx, binary, args...) }, upstream)
			defer run.stop(t)
			connection := func(peer *tls.Certificate, version uint16) *http.Client {
				tlsConfig := &tls.Config{RootCAs: roots, MinVersion: version, MaxVersion: version}
				if peer != nil {
					tlsConfig.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return peer, nil }
				}
				tr := &http.Transport{TLSClientConfig: tlsConfig, DisableKeepAlives: true}
				return &http.Client{Transport: tr, Timeout: 2 * time.Second}
			}
			trusted := connection(&good, tls.VersionTLS13)
			defer trusted.CloseIdleConnections()
			url := "https://" + address + "/metrics"
			// A manager may export process-wide counters. Observe deltas
			// across rotations without assuming a fresh upstream registry.
			var reads, failures float64
			scrape := func(want rotationLeaf, requireSuccess bool) (bool, string) {
				t.Helper()
				response, err := trusted.Get(url)
				if err != nil {
					return false, err.Error()
				}
				defer response.Body.Close()
				if response.StatusCode != 200 || response.TLS == nil || response.TLS.Version != tls.VersionTLS13 {
					t.Fatalf("unexpected metrics response HTTP %d", response.StatusCode)
				}
				if !bytes.Equal(response.TLS.PeerCertificates[0].Raw, want.der) {
					return false, "wrong serving certificate"
				}
				parser := expfmt.NewTextParser(model.LegacyValidation)
				families, err := parser.TextToMetricFamilies(response.Body)
				checkAPI(t, err)
				counter := func(name, help string) float64 {
					t.Helper()
					family := families[name]
					if family == nil || family.GetType().String() != "COUNTER" || family.GetHelp() != help ||
						len(family.GetMetric()) != 1 || len(family.GetMetric()[0].GetLabel()) != 0 ||
						family.GetMetric()[0].GetCounter() == nil {
						t.Fatalf("expected one unlabelled counter %s", name)
					}
					n := family.GetMetric()[0].GetCounter().GetValue()
					if n < 0 || math.IsNaN(n) || math.IsInf(n, 0) || n != math.Trunc(n) {
						t.Fatalf("invalid certificate counter %s: %v", name, n)
					}
					return n
				}
				r := counter("certwatcher_read_certificate_total", "Total number of certificate reads")
				f := counter("certwatcher_read_certificate_errors_total", "Total number of certificate read errors")
				if r <= 0 || r < reads || f < failures || f > r {
					t.Fatalf("invalid certificate reads/errors %g/%g after %g/%g", r, f, reads, failures)
				}
				reads, failures = r, f
				workers, success := false, false
				for _, family := range []string{"max_concurrent_reconciles", "reconcile_total"} {
					for _, row := range families["controller_runtime_"+family].GetMetric() {
						labels := map[string]string{}
						for _, l := range row.GetLabel() {
							labels[l.GetName()] = l.GetValue()
						}
						if labels["controller"] != controllerName {
							continue
						}
						if family == "max_concurrent_reconciles" && row.GetGauge().GetValue() == 4 {
							workers = true
						}
						if family == "reconcile_total" && labels["result"] == "success" && row.GetCounter().GetValue() >= 1 {
							success = true
						}
					}
				}
				return workers && (!requireSuccess || success), fmt.Sprintf("workers=%t success=%t", workers, success)
			}
			awaitOperator(t, run, "mutual TLS scrape", func() (bool, string) { return scrape(initial, false) })
			for _, bad := range []*http.Client{connection(nil, tls.VersionTLS13), connection(&foreign, tls.VersionTLS13), connection(&good, tls.VersionTLS12)} {
				resp, err := bad.Get(url)
				bad.CloseIdleConnections()
				if err == nil {
					resp.Body.Close()
					t.Fatalf("unauthenticated or legacy TLS caller received HTTP %d", resp.StatusCode)
				}
				if e, ok := err.(net.Error); ok && e.Timeout() {
					t.Fatal("failed TLS handshake timed out")
				}
			}
			priorReads, priorFailures := reads, failures
			publishWebhookSecret(t, dir, "mismatch", replacement.cert, initial.key)
			time.Sleep(3 * interval)
			if ok, why := scrape(initial, false); !ok {
				t.Fatalf("invalid pair displaced working certificate: %s", why)
			}
			awaitOperator(t, run, "failed serving identity reload", func() (bool, string) {
				if ok, why := scrape(initial, false); !ok {
					return false, why
				}
				return reads > priorReads && failures > priorFailures,
					fmt.Sprintf("reads/errors %g/%g, previously %g/%g", reads, failures, priorReads, priorFailures)
			})
			readsAtFailure := reads
			publishWebhookSecret(t, dir, "v2", replacement.cert, replacement.key)
			awaitOperator(t, run, "metrics certificate rotation", func() (bool, string) { return scrape(replacement, false) })
			if reads <= readsAtFailure {
				t.Fatal("new serving identity without a new certificate read")
			}
			root := upstreamGreeting()
			root.SetName("after-rotation")
			root.SetNamespace(c.ns)
			root.Object["spec"] = map[string]any{"message": "still running"}
			_, err := c.greetings.Create(ctx, root, metav1.CreateOptions{})
			checkAPI(t, err)
			awaitOperator(t, run, "controller after metrics rotation", func() (bool, string) {
				got, err := c.greetings.Get(ctx, root.GetName(), metav1.GetOptions{})
				checkAPI(t, err)
				ready, _, _ := unstructured.NestedBool(got.Object, "status", "ready")
				if !ready {
					return false, "waiting for Ready"
				}
				return scrape(replacement, true)
			})
		})
	}
}
