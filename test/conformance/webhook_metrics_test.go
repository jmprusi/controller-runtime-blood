package conformance

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// controller-runtime v0.25.3 pkg/webhook/internal/metrics.InstrumentedHook
// pre-registers in-flight gauges and 200/500 counters, but creates latency
// observations only when an instrumented handler completes.
type webhookCount struct{ path, code string }

func checkWebhookMetrics(t *testing.T, address string, counts map[webhookCount]int, pending map[string]int) map[string]float64 {
	t.Helper()
	r := readRuntimeMetrics(address)
	if r.err != nil {
		t.Fatal(r.err)
	}
	if bytes.Contains(r.body, []byte(privateMessage)) {
		t.Fatal("webhook data in metrics")
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(bytes.NewReader(r.body))
	if err != nil {
		t.Fatal(err)
	}
	const prefix = "controller_runtime_webhook_"
	want := map[webhookCount]float64{}
	completed := map[string]uint64{}
	for k, n := range counts {
		want[k] = float64(n)
		want[webhookCount{k.path, ""}] = float64(pending[k.path])
		if n > 0 {
			completed[k.path] += uint64(n)
		}
	}
	got := map[webhookCount]float64{}
	durations := map[string]float64{}
	for name, f := range families {
		if !strings.HasPrefix(name, prefix) {
			continue
		}
		short := strings.TrimPrefix(name, prefix)
		kind := map[string]string{"requests_total": "COUNTER", "requests_in_flight": "GAUGE", "latency_seconds": "HISTOGRAM"}[short]
		if kind == "" || f.GetType().String() != kind || f.GetHelp() == "" {
			t.Fatalf("unexpected webhook metric, HELP or TYPE for %s", name)
		}
		for _, m := range f.Metric {
			labels := map[string]string{}
			for _, l := range m.Label {
				labels[l.GetName()] = l.GetValue()
			}
			path := labels["webhook"]
			n := 1
			if kind == "COUNTER" {
				n = 2
			}
			if path == "" || len(m.Label) != n || len(labels) != n || n == 2 && labels["code"] == "" {
				t.Fatalf("unexpected labels on %s: %v", name, labels)
			}
			if kind != "HISTOGRAM" {
				k := webhookCount{path, labels["code"]}
				if _, ok := got[k]; ok {
					t.Fatalf("duplicate webhook sample %+v", k)
				}
				if kind == "GAUGE" {
					got[k] = m.GetGauge().GetValue()
				} else {
					got[k] = m.GetCounter().GetValue()
				}
				continue
			}
			h := m.GetHistogram()
			if _, dup := durations[path]; dup || completed[path] == 0 || h == nil || h.SampleCount == nil || h.SampleSum == nil || h.GetSampleCount() != completed[path] || len(h.Bucket) != 13 {
				t.Fatalf("unexpected latency histogram %s: %v, want %d completions", path, h, completed[path])
			}
			sum := h.GetSampleSum()
			if math.IsNaN(sum) || math.IsInf(sum, 0) || sum < 0 {
				t.Fatalf("bad duration sum %v", sum)
			}
			durations[path] = sum
			var previous uint64
			for i, b := range h.Bucket {
				bound := b.GetUpperBound()
				if i < 12 && !(math.Abs(bound/math.Pow10(i-8)-1) < 1e-12) || i == 12 && !math.IsInf(bound, 1) || b.CumulativeCount == nil || b.GetCumulativeCount() < previous {
					t.Fatalf("invalid bucket %d of %s: %v", i, path, b)
				}
				previous = b.GetCumulativeCount()
			}
			if previous != completed[path] {
				t.Fatalf("+Inf count for %s = %d, want %d", path, previous, completed[path])
			}
		}
	}
	if !reflect.DeepEqual(got, want) || len(durations) != len(completed) {
		t.Fatalf("webhook series %v, want %v; latency sums %v, want counts %v", got, want, durations, completed)
	}
	return durations
}

// Read the intermediate 100 response before scraping. This proves the server
// is waiting for our body, independently of connection or scheduling delays.
func (w webhook) pendingReview(t *testing.T) (*tls.Conn, func()) {
	t.Helper()
	req := admissionRequest("CREATE", greeting("kai", "1", privateMessage))
	data := webhookJSON(t, reviewEnvelope(validatePath, req))
	c, finish := w.pendingWebhookBody(t, "POST", validatePath, data)
	return c, func() {
		t.Helper()
		if webhookResponse(t, validatePath, req, finish())["allowed"] != true {
			t.Fatal("valid review rejected")
		}
	}
}

func (w webhook) pendingWebhookBody(t *testing.T, method, path string, data []byte) (*tls.Conn, func() []byte) {
	t.Helper()
	c, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", w.address, w.config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if err := c.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(c, "%s %s?request=%s HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nExpect: 100-continue\r\n\r\n", method, path, privateMessage, w.address, len(data)); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(c)
	read := func(code int) []byte {
		t.Helper()
		r, err := http.ReadResponse(reader, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		if r.StatusCode != code {
			t.Fatalf("expected %d, got %s", code, r.Status)
		}
		b, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	read(100)
	return c, func() []byte {
		t.Helper()
		if _, err := c.Write(data); err != nil {
			t.Fatal(err)
		}
		return read(200)
	}
}

func TestWebhookMetrics(t *testing.T) {
	const discovery = "/apis/lab.example/v1"
	t.Run("disabled", func(t *testing.T) {
		a, _, address := observedManager(t, clientBinary(t), devController+" --watch", false)
		held := a.expect("GET", discovery, nil)
		checkWebhookMetrics(t, address, nil, nil)
		stopManager(a, syscall.SIGTERM, held)
	})
	ca := newServiceCA(t, "metrics-server")
	pair := ca.issue(t, 2, 0)
	for mode, controller := range map[string]string{"manager": "dev-sync", "operator": "greetings"} {
		t.Run(mode, func(t *testing.T) {
			port := loopback(t)
			address := port.Addr().String()
			port.Close()
			a, addr := startServiceWebhook(t, mode, pair, metricsFlag+address)
			held := a.expect("GET", discovery, nil)
			cfg := &tls.Config{RootCAs: ca.roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS13}
			w := webhook{addr, cfg, &http.Client{Transport: &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true}, Timeout: 3 * time.Second}}
			counts := map[webhookCount]int{}
			for _, p := range []string{validatePath, mutatePath, convertPath, auditPath} {
				counts[webhookCount{p, "200"}] = 0
				counts[webhookCount{p, "500"}] = 0
			}
			check := func(active int) map[string]float64 {
				t.Helper()
				return checkWebhookMetrics(t, address, counts, map[string]int{validatePath: active})
			}
			check(0)
			w.send(t, "GET", "/healthz", "", nil, "", 200)
			w.send(t, "POST", "/"+privateMessage, "application/json", []byte("{}"), "", 404)
			old := cfg.Clone()
			old.MinVersion, old.MaxVersion = tls.VersionTLS12, tls.VersionTLS12
			if c, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", addr, old); err == nil {
				c.Close()
				t.Fatal("accepted TLS 1.2")
			}
			check(0)
			_, first := w.pendingReview(t)
			_, second := w.pendingReview(t)
			check(2)
			time.Sleep(120 * time.Millisecond)
			first()
			counts[webhookCount{validatePath, "200"}]++
			before := check(1)
			if before[validatePath] < 0.1 {
				t.Fatalf("held request latency %v", before)
			}
			second()
			counts[webhookCount{validatePath, "200"}]++
			if next := check(0); next[validatePath] < before[validatePath]+0.1 {
				t.Fatalf("missing second duration %v -> %v", before, next)
			}

			// The status inside a review differs from the HTTP status code.
			denial := w.review(t, validatePath, admissionRequest("CREATE", greeting("kai", "2", " ")))
			if denial["allowed"] != false || fmt.Sprint(denial["status"].(object)["code"]) != "422" {
				t.Fatalf("expected invalid admission, got %v", denial)
			}
			counts[webhookCount{validatePath, "200"}]++
			conversion := w.review(t, convertPath, object{"uid": "unserved", "desiredAPIVersion": "lab.example/v100", "objects": []object{}})
			if conversion["result"].(object)["status"] != "Failure" {
				t.Fatal("expected failure")
			}
			counts[webhookCount{convertPath, "200"}]++
			w.review(t, mutatePath, admissionRequest("CREATE", greeting("kai", "3", "ok")))
			counts[webhookCount{mutatePath, "200"}]++
			audited := w.review(t, auditPath, admissionRequest("CREATE", greeting("kai", "4", privateMessage)))
			if audited["allowed"] != true || audited["auditAnnotations"] == nil {
				t.Fatal("expected audited admission")
			}
			counts[webhookCount{auditPath, "200"}]++
			check(0)
			for _, tc := range []struct {
				method, path, media, transfer string
				body                          []byte
				code                          int
			}{
				{"POST", validatePath, "application/json", "", []byte("{"), 400},
				{"GET", validatePath, "", "", nil, 405},
				{"POST", mutatePath, "text/plain", "", []byte("{}"), 415},
				{"POST", convertPath, "application/json", "100-continue", make([]byte, 3<<20+1), 413},
			} {
				w.send(t, tc.method, tc.path, tc.media, tc.body, tc.transfer, tc.code)
				counts[webhookCount{tc.path, strconv.Itoa(tc.code)}]++
			}
			check(0)
			managerMetrics(t, address, 1, map[string]controllerSamples{controller: {}})
			slow, _ := w.pendingReview(t)
			check(1)
			stopManager(a, syscall.SIGTERM, held)
			w.checkClosed(t, slow)
		})
	}
}
