package conformance

import (
	"bytes"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"io"
	"math"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// client-go/rest/request.go observes DNSStartInfo.Host on DNSDone.
// controller-runtime v0.25.3 pkg/metrics/client_go_adapter.go registers
// this family with one host label and the default duration buckets.
func TestRESTDNSMetrics(t *testing.T) {
	binary := clientBinary(t)
	const (
		dns        = "rest_client_dns_resolution_duration_seconds"
		opt        = "--rest-metrics=dns"
		serverName = "api.example.test"
		prefix     = "/secret-prefix/tenant"
		proxyAuth  = "dns-user:proxy-private"
		remote     = "only-on-tunnel.invalid:4443"
	)
	bounds := []float64{0.005, 0.025, 0.1, 0.25, 0.5, 1, 2, 4, 8, 15, 30, 60, math.Inf(1)}
	type sample struct {
		count uint64
		sum   float64
	}
	// The API request is held before headers, so HTTP attempts cannot
	// advance while we check the completed lookup and scrape diagnostics.
	scrape := func(t *testing.T, address, authority string, enabled, duration bool, completed int) sample {
		t.Helper()
		r := readRuntimeMetrics(address)
		if r.err != nil {
			t.Fatal(r.err)
		}
		for _, private := range []string{serverName, prefix, fixtureSecret, "dns-user", "proxy-private", base64.StdEncoding.EncodeToString([]byte(proxyAuth))} {
			if bytes.Contains(r.body, []byte(private)) {
				t.Fatal("credentials or private endpoint configuration in metrics")
			}
		}
		parser := expfmt.NewTextParser(model.LegacyValidation)
		families, err := parser.TextToMetricFamilies(bytes.NewReader(r.body))
		if err != nil {
			t.Fatal(err)
		}
		// The ordinary REST metrics use the API authority, even when only
		// the proxy address was resolved by the local client.
		for _, name := range []string{"rest_client_requests_total", restLatency} {
			f := families[name]
			if completed == 0 || (name == restLatency && !duration) {
				if f != nil {
					t.Fatalf("unexpected %s before an observation", name)
				}
				continue
			}
			if len(f.GetMetric()) != 1 {
				t.Fatalf("want one %s series", name)
			}
			m := f.GetMetric()[0]
			var host string
			for _, l := range m.Label {
				if l.GetName() == "host" {
					host = l.GetValue()
				}
			}
			if host != authority {
				t.Fatalf("%s host %q want %q", name, host, authority)
			}
			if name == restLatency {
				if n := m.GetHistogram().GetSampleCount(); n != uint64(completed) {
					t.Fatalf("REST duration count %d want %d", n, completed)
				}
			} else if n := m.GetCounter().GetValue(); n != float64(completed) {
				t.Fatalf("REST requests %v want %d", n, completed)
			}
		}
		f := families[dns]
		if !enabled {
			if f != nil || bytes.Contains(r.body, []byte(dns)) {
				t.Fatal("DNS metrics emitted without an opted-in local lookup")
			}
			return sample{}
		}
		if f.GetType().String() != "HISTOGRAM" || f.GetHelp() != "DNS resolver latency in seconds. Broken down by host." || len(f.GetMetric()) != 1 {
			t.Fatalf("unexpected DNS metric family %v", f)
		}
		m := f.GetMetric()[0]
		if len(m.Label) != 1 || m.Label[0].GetName() != "host" || m.Label[0].GetValue() != "localhost" {
			t.Fatalf("expected only the locally resolved hostname, got %v", m.Label)
		}
		h := m.GetHistogram()
		if h == nil || h.SampleCount == nil || h.SampleSum == nil || h.GetSampleCount() == 0 || h.GetSampleSum() < 0 || math.IsNaN(h.GetSampleSum()) || math.IsInf(h.GetSampleSum(), 0) || len(h.Bucket) != len(bounds) {
			t.Fatalf("invalid DNS histogram %v", h)
		}
		var last uint64
		for i, b := range h.Bucket {
			if b.GetUpperBound() != bounds[i] || b.CumulativeCount == nil || b.GetCumulativeCount() < last || b.GetCumulativeCount() > h.GetSampleCount() {
				t.Fatalf("invalid cumulative DNS bucket %d (%v)", i, b)
			}
			last = b.GetCumulativeCount()
		}
		if last != h.GetSampleCount() {
			t.Fatal("DNS +Inf bucket differs from count")
		}
		return sample{h.GetSampleCount(), h.GetSampleSum()}
	}
	for name, tc := range map[string]struct {
		host, flag         string
		numeric, proxy, h2 bool
	}{
		"direct":        {"manager", opt, false, false, false},
		"h2-combined":   {"manager", "--rest-metrics=duration,dns", false, false, true},
		"requests":      {"requests", opt, false, false, false},
		"operator":      {"operator", opt, false, false, false},
		"disabled":      {"manager", "", false, false, false},
		"other-metric":  {"manager", "--rest-metrics=duration", false, false, true},
		"literal":       {"manager", opt, true, false, false},
		"proxy-name":    {"manager", opt, false, true, true},
		"proxy-literal": {"manager", opt, true, true, false},
	} {
		t.Run(name, func(t *testing.T) {
			cert, ca := clientChain(t, serverName)
			a := &reconcileAPI{token: fixtureSecret + "-dns", root: prefix + people}
			var probe, addr, authority string
			a.queueAPI = startScripted(t, binary, func(s *httptest.Server) []string {
				s.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
				s.EnableHTTP2 = tc.h2
				s.StartTLS()
				origin := s.Listener.Addr().String()
				authority = origin
				if !tc.numeric {
					authority = strings.Replace(origin, "127.0.0.1", "localhost", 1)
				}
				l := loopback(t)
				defer l.Close()
				addr = l.Addr().String()
				args := []string{tc.host, "kubeconfig"}
				switch tc.host {
				case "operator":
					args = append(args, "dev")
				case "requests":
					args = append(args, personVersion, "Person", "dev")
				case "manager":
					p := loopback(t)
					defer p.Close()
					probe = p.Addr().String()
					args = append(args, devController, probeFlag+probe)
				}
				args = append(args, "--watch", metricsFlag+addr, "--kubeconfig-server-options")
				if tc.flag != "" {
					args = append(args, tc.flag)
				}
				if tc.h2 {
					args = append(args, "--http2")
				}
				cluster := object{"tls-server-name": serverName, "certificate-authority": strings.TrimPrefix(ca, "--ca-file=")}
				if tc.proxy {
					authority = remote
					tunnel := newTunnelProxy(t, origin, "http://", authority, "HTTP/1.1 200 Connection Established\r\n\r\n", proxyAuth, true, nil)
					endpoint := tunnel.endpoint
					if !tc.numeric {
						endpoint = strings.Replace(endpoint, "127.0.0.1", "localhost", 1)
					}
					cluster["proxy-url"] = strings.Replace(endpoint, "http://", "http://"+proxyAuth+"@", 1)
					args = append(args, "--kubeconfig-proxy", "--kubeconfig-proxy-auth")
				}
				cluster["server"] = "https://" + authority + prefix
				cfg := object{"apiVersion": "v1", "kind": "Config", "current-context": "dev",
					"contexts": []object{{"name": "dev", "context": object{"cluster": "api", "user": "demo"}}},
					"clusters": []object{{"name": "api", "cluster": cluster}},
					"users":    []object{{"name": "demo", "user": object{"token": a.token}}}}
				raw, err := json.Marshal(cfg)
				if err != nil {
					t.Fatal(err)
				}
				file := filepath.Join(t.TempDir(), "kubeconfig")
				if err := os.WriteFile(file, raw, 0600); err != nil {
					t.Fatal(err)
				}
				return append(args, "--kubeconfig="+file)
			})
			d := a.expect("GET", prefix+"/apis/lab.example/v1", nil)
			if d.Host != authority || d.TLS == nil || d.TLS.ServerName != serverName || (d.ProtoMajor == 2) != tc.h2 || d.Request.Header.Get("Proxy-Authorization") != "" {
				t.Fatal("wrong API authority, TLS identity, protocol or proxy credentials")
			}
			enabled := strings.Contains(tc.flag, "dns") && !tc.numeric
			check := func(completed int) sample {
				t.Helper()
				return scrape(t, addr, authority, enabled, strings.Contains(tc.flag, "duration"), completed)
			}
			first := check(0)
			if tc.host != "manager" {
				stopManager(a, syscall.SIGTERM, d)
				return
			}
			checkProbe(t, probe, "GET", "/healthz", 200)
			checkProbe(t, probe, "GET", "/readyz", 503)
			if check(0) != first {
				t.Fatal("diagnostics caused extra DNS observations")
			}
			io.WriteString(d.ResponseWriter, groupDiscovery)
			close(d.done)
			list := a.page("")
			second := check(1)
			list.ok(personList("rv"))
			w := a.watch("rv")
			last := check(2)
			// Resolver and connection reuse policies differ. Require a real
			// sample and monotone observations rather than one per HTTP verb.
			if second.count < first.count || second.sum < first.sum || last.count < second.count || last.sum < second.sum {
				t.Fatal("DNS observations decreased between requests")
			}
			stopManager(a, syscall.SIGTERM, w)
		})
	}
	t.Run("loopback-port", func(t *testing.T) {
		a, addr := observedRequests(t, binary, opt)
		page := a.expect("GET", people, nil)
		scrape(t, addr, page.Host, false, false, 1)
		stopManager(a, syscall.SIGTERM, page)
	})
	for mode, flags := range map[string]string{"repeat": "dns,dns", "case": "DNS", "duplicate-flag": "dns --rest-metrics=dns"} {
		t.Run("invalid-"+mode, func(t *testing.T) {
			a, _, _ := observedManager(t, binary, devController+" --watch --rest-metrics="+flags, false)
			a.finish(true)
		})
	}
	t.Run("invalid-no-listener", func(t *testing.T) {
		startRuntime(t, binary, "manager", devController+" --watch "+opt, false).finish(true)
	})
}
