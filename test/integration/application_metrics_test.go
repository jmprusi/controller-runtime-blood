//go:build offline

package integration

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

const applicationHelp = "Completed work. Path \\\\queue\nTwo tenants."
const applicationQueue = "café \"blue\"\\line\nnext"

func referenceApplicationMetrics(t *testing.T) string {
	t.Helper()
	registry := prometheus.NewRegistry()
	counter := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "sample_work_total", Help: applicationHelp}, []string{"queue", "result"})
	gauge := prometheus.NewGauge(prometheus.GaugeOpts{Name: "sample_offset", Help: "Current worker offset."})
	latency := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "sample_seconds", Help: "Work duration.", Buckets: []float64{0.1, 0.5, 1}}, []string{"queue"})
	registry.MustRegister(counter, gauge, latency)
	counter.WithLabelValues("discard", "error").Inc()
	if !counter.DeleteLabelValues("discard", "error") {
		t.Fatal("missing retired series")
	}
	for range 2 {
		counter.WithLabelValues(applicationQueue, "ok").Add(2.25)
		gauge.Set(-2.5)
		for _, value := range []float64{0, 0.25, 1, 1.25} {
			latency.WithLabelValues(applicationQueue).Observe(value)
		}
	}
	srv := httptest.NewServer(promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	t.Cleanup(srv.Close)
	return srv.URL + "/metrics"
}

// Use the real manager metrics listener and two cached ConfigMap callbacks.
// No cluster, discovery service or credentials outside this test are used.
func bloodApplicationMetrics(t *testing.T) string {
	t.Helper()
	fixture := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method != "GET":
			t.Errorf("unexpected method %s", r.Method)
			w.WriteHeader(405)
		case r.URL.Path == "/api/v1":
			fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true}]}`)
		case r.URL.Path != "/api/v1/namespaces/dev/configmaps":
			t.Errorf("unexpected endpoint %s", r.URL.Path)
			w.WriteHeader(404)
		case r.URL.Query().Get("watch") == "true":
			w.WriteHeader(200)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		default:
			fmt.Fprint(w, `{"apiVersion":"v1","kind":"ConfigMapList","metadata":{"resourceVersion":"3"},"items":[{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"first","namespace":"dev","uid":"one","resourceVersion":"1"}},{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"second","namespace":"dev","uid":"two","resourceVersion":"2"}}]}`)
		}
	}))
	t.Cleanup(fixture.Close)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--application-metrics", strings.TrimPrefix(fixture.URL, "http://127.0.0.1:"))
	cmd.Stdin = strings.NewReader(addr)
	cmd.Env = []string{"PATH=", "HOME=" + t.TempDir()}
	var log bytes.Buffer
	cmd.Stderr = &log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		if err := cmd.Wait(); err != nil {
			t.Errorf("manager exit: %v %s", err, log.String())
		}
	})
	return "http://" + addr + "/metrics"
}

func TestApplicationMetrics(t *testing.T) {
	for _, host := range []struct {
		name  string
		start func(*testing.T) string
	}{
		{"upstream", referenceApplicationMetrics}, {"bloodclient", bloodApplicationMetrics},
	} {
		t.Run(host.name, func(t *testing.T) {
			url := host.start(t)
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			c := http.Client{Timeout: time.Second}
			var families map[string]*dto.MetricFamily
			for {
				if ctx.Err() != nil {
					t.Fatal("waiting for both observations")
				}
				req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
				if err != nil {
					t.Fatal(err)
				}
				reply, err := c.Do(req)
				if err != nil {
					time.Sleep(10 * time.Millisecond)
					continue
				}
				raw, err := io.ReadAll(reply.Body)
				reply.Body.Close()
				if err != nil || reply.StatusCode != 200 {
					t.Fatalf("scrape %d: %v", reply.StatusCode, err)
				}
				parser := expfmt.NewTextParser(model.LegacyValidation)
				families, err = parser.TextToMetricFamilies(bytes.NewReader(raw))
				if err != nil {
					t.Fatal(err)
				}
				hist := families["sample_seconds"].GetMetric()
				if len(hist) == 1 && hist[0].GetHistogram().GetSampleCount() >= 8 {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			one := func(name, help string, kind dto.MetricType, labels map[string]string) *dto.Metric {
				t.Helper()
				f := families[name]
				if f == nil || f.GetHelp() != help || f.GetType() != kind || len(f.GetMetric()) != 1 {
					t.Fatalf("wrong family %s: %v", name, f)
				}
				m := f.GetMetric()[0]
				got := map[string]string{}
				for _, label := range m.GetLabel() {
					got[label.GetName()] = label.GetValue()
				}
				if !maps.Equal(got, labels) || len(m.GetLabel()) != len(labels) {
					t.Fatalf("wrong labels for %s: %v", name, got)
				}
				return m
			}
			counter := one("sample_work_total", applicationHelp, dto.MetricType_COUNTER, map[string]string{"queue": applicationQueue, "result": "ok"})
			gauge := one("sample_offset", "Current worker offset.", dto.MetricType_GAUGE, nil)
			hist := one("sample_seconds", "Work duration.", dto.MetricType_HISTOGRAM, map[string]string{"queue": applicationQueue}).GetHistogram()
			if counter.GetCounter().GetValue() != 4.5 || gauge.GetGauge().GetValue() != -2.5 || hist.GetSampleCount() != 8 || hist.GetSampleSum() != 5 {
				t.Fatalf("wrong observations: %v %v %v", counter, gauge, hist)
			}
			if len(hist.GetBucket()) != 4 {
				t.Fatalf("wrong bucket count: %v", hist)
			}
			for i, b := range hist.GetBucket() {
				if b.GetCumulativeCount() != uint64(2*(i+1)) || i < 3 && b.GetUpperBound() != []float64{0.1, 0.5, 1}[i] || i == 3 && b.GetUpperBound() < 1e100 {
					t.Fatalf("bucket %d: %v", i, b)
				}
			}
		})
	}
}
