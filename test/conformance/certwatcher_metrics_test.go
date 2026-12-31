package conformance

import (
	"bytes"
	"crypto/tls"
	"io"
	"math"
	"net/http"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// controller-runtime v0.25.3 pkg/certwatcher exports one pair of counters
// for the process. A failed read contributes to both of them.
type certReadCounts struct{ reads, failures int }

func certReadMetrics(t *testing.T, body []byte) certReadCounts {
	t.Helper()
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	counter := func(name, help string) int {
		t.Helper()
		f := families[name]
		if f == nil || f.GetType().String() != "COUNTER" || f.GetHelp() != help ||
			len(f.Metric) != 1 || len(f.Metric[0].Label) != 0 || f.Metric[0].Counter == nil {
			t.Fatalf("want one unlabelled counter %s with HELP %q", name, help)
		}
		n := f.Metric[0].Counter.GetValue()
		if n < 0 || math.IsNaN(n) || math.IsInf(n, 0) || n != math.Trunc(n) {
			t.Fatalf("invalid watcher count %s = %g", name, n)
		}
		return int(n)
	}
	return certReadCounts{
		counter("certwatcher_read_certificate_total", "Total number of certificate reads"),
		counter("certwatcher_read_certificate_errors_total", "Total number of certificate read errors"),
	}
}

func TestCertWatcherMetrics(t *testing.T) {
	binary := clientBinary(t)
	const discovery = "/apis/lab.example/v1"
	t.Run("no-serving-tls", func(t *testing.T) {
		a, _, addr := observedManager(t, binary, devController+" --watch", false)
		held := a.expect("GET", discovery, nil)
		r := readRuntimeMetrics(addr)
		if r.err != nil {
			t.Fatal(r.err)
		}
		if got := certReadMetrics(t, r.body); got != (certReadCounts{}) {
			t.Fatalf("unexpected watcher activity %+v", got)
		}
		stopManager(a, syscall.SIGTERM, held)
	})
	for _, tt := range []struct {
		name, host       string
		metrics, webhook bool
		rotate           bool
	}{
		{"static", "manager", false, false, false},
		{"metrics-at-start", "manager", true, false, false},
		{"webhook-at-start", "operator", false, true, false},
		{"two-at-start", "manager", true, true, false},
		{"metrics-rotation", "manager", true, false, true},
		{"webhook-rotation", "operator", false, true, true},
		{"combined-rotation", "manager", true, true, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ca := newServiceCA(t, "fixture issuer")
			m, w := ca.issue(t, 2, 0), ca.issue(t, 3, 0)
			nextM, nextW := ca.issue(t, 4, 0), ca.issue(t, 5, 0)
			metrics, hook := loopback(t), loopback(t)
			ma, wa := metrics.Addr().String(), hook.Addr().String()
			metrics.Close()
			hook.Close()
			args := devController
			if tt.host == "operator" {
				args = "dev"
			}
			args += " --watch " + metricsFlag + ma + " --metrics-tls-cert-file=" + m.cert + " --metrics-tls-key-file=" + m.key +
				" --webhook-bind-address=" + wa + " --tls-cert-file=" + w.cert + " --tls-key-file=" + w.key
			delay := "86400000"
			if tt.rotate {
				delay = "40"
			}
			enabled := 0
			if tt.metrics {
				args += " --metrics-tls-reload-ms=" + delay
				enabled++
			}
			if tt.webhook {
				args += " --tls-reload-ms=" + delay
				enabled++
			}
			a := startRuntime(t, binary, tt.host, args, false)
			held := a.expect("GET", discovery, nil)
			client := func(cfg *tls.Config) *http.Client {
				return &http.Client{
					Timeout:       3 * time.Second,
					Transport:     &http.Transport{DisableKeepAlives: true, TLSClientConfig: cfg},
					CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
				}
			}
			c := client(&tls.Config{RootCAs: ca.roots, MinVersion: tls.VersionTLS13})
			get := func(addr, path string, want servicePair) []byte {
				t.Helper()
				res, err := c.Get("https://" + addr + path)
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				if res.StatusCode != 200 || res.TLS == nil || !bytes.Equal(res.TLS.PeerCertificates[0].Raw, want.der) {
					t.Fatalf("%s wrong serving identity or status %s", path, res.Status)
				}
				b, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
				if err != nil {
					t.Fatal(err)
				}
				return b
			}
			observe := func(wantM, wantW servicePair) certReadCounts {
				t.Helper()
				if !bytes.Equal(bytes.TrimSpace(get(wa, "/healthz", wantW)), []byte("ok")) {
					t.Fatal("webhook unavailable")
				}
				return certReadMetrics(t, get(ma, "/metrics", wantM))
			}
			first := observe(m, w)
			if !tt.rotate {
				want := certReadCounts{reads: enabled}
				if first != want {
					t.Fatalf("startup %+v, want %+v", first, want)
				}
				// These clients fail before reading a serving pair again. A TLS
				// protocol error alone must leave both counters unchanged.
				legacy := client(&tls.Config{RootCAs: ca.roots, MaxVersion: tls.VersionTLS12})
				for _, addr := range []string{ma, wa} {
					if res, err := legacy.Get("https://" + addr + "/healthz"); err == nil {
						res.Body.Close()
						t.Fatal("TLS 1.2 unexpectedly accepted")
					} else if os.IsTimeout(err) {
						t.Fatal(err)
					}
				}
				if got := observe(m, w); got != want {
					t.Fatalf("handshake failure changed counters %+v, want %+v", got, want)
				}
				stopManager(a, syscall.SIGTERM, held)
				return
			}
			// On a slow startup the first handshake can also be the first
			// on-demand refresh. Each new pair of connections below crosses
			// one interval and contributes exactly one read per enabled listener.
			if first.failures != 0 || first.reads < enabled || first.reads > 2*enabled {
				t.Fatalf("startup %+v", first)
			}
			want := first
			check := func(stage string, wantM, wantW servicePair, errors int) {
				t.Helper()
				time.Sleep(90 * time.Millisecond)
				want.reads += enabled
				want.failures += errors
				if got := observe(wantM, wantW); got != want {
					t.Fatalf("%s: %+v, want %+v", stage, got, want)
				}
			}
			replace := func(path, src string) {
				t.Helper()
				b, err := os.ReadFile(src)
				if err != nil {
					t.Fatal(err)
				}
				if err = os.WriteFile(path+".new", b, 0600); err != nil {
					t.Fatal(err)
				}
				if err = os.Rename(path+".new", path); err != nil {
					t.Fatal(err)
				}
			}
			check("unchanged", m, w, 0)
			replace(m.cert, nextM.cert)
			replace(w.cert, nextW.cert)
			check("mismatched keys", m, w, enabled)
			replace(m.key, nextM.key)
			wantM, wantW := m, w
			if tt.metrics {
				wantM = nextM
			}
			failed := 0
			if tt.webhook {
				failed = 1
			}
			check("metrics restored", wantM, w, failed)
			replace(w.key, nextW.key)
			if tt.webhook {
				wantW = nextW
			}
			check("webhook restored", wantM, wantW, 0)
			if err := os.Remove(w.key); err != nil {
				t.Fatal(err)
			}
			replace(m.cert, m.key)
			check("missing key and malformed certificate", wantM, wantW, enabled)
			replace(m.cert, nextM.cert)
			replace(w.key, nextW.key)
			check("both valid", wantM, wantW, 0)
			stopManager(a, syscall.SIGTERM, held)
		})
	}
}
