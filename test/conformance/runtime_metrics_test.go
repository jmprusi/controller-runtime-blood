package conformance

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// controller-runtime v0.25.3 pkg/internal/controller/metrics/metrics.go.
// Keep these independent of either implementation.
var reconcileBounds = [...]float64{
	0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.2, 0.25, 0.3, 0.35, 0.4, 0.45, 0.5,
	0.6, 0.7, 0.8, 0.9, 1, 1.25, 1.5, 1.75, 2, 2.5, 3, 3.5, 4, 4.5, 5, 6, 7, 8, 9, 10, 15, 20, 25, 30, 40, 50, 60, math.Inf(1),
}

type runtimeCounts struct {
	workers, active, success, failures, terminal, timeouts, delayed, requeue float64
	typed                                                                    bool // A managed typed stage has no legacy mirror_* series.
}
type runtimeDuration struct {
	seconds float64
	count   uint64
	buckets [len(reconcileBounds)]uint64
}

func (h runtimeDuration) follows(t *testing.T, previous runtimeDuration) {
	t.Helper()
	if h.count < previous.count || h.seconds < previous.seconds {
		t.Fatalf("duration regressed from %+v to %+v", previous, h)
	}
	for i, n := range h.buckets {
		if n < previous.buckets[i] {
			t.Fatalf("bucket le=%g fell from %d to %d", reconcileBounds[i], previous.buckets[i], n)
		}
	}
}

// Read separately from parsing so concurrent scrapes can report errors
// and assert monotonicity on the test goroutine.
type metricsResponse struct {
	body []byte
	err  error
}

func readRuntimeMetrics(address string) metricsResponse {
	client := http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Get("http://" + address + "/metrics")
	if err != nil {
		return metricsResponse{err: err}
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return metricsResponse{err: fmt.Errorf("scrape returned %s", resp.Status)}
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	return metricsResponse{data, err}
}

func (r metricsResponse) parse(t *testing.T, want map[string]runtimeCounts, stable bool) map[string]runtimeDuration {
	t.Helper()
	if r.err != nil {
		t.Fatal(r.err)
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	families, err := parser.TextToMetricFamilies(bytes.NewReader(r.body))
	if err != nil {
		t.Fatal(err)
	}
	const prefix = "controller_runtime_"
	expected := map[sampleKey]float64{}
	for c, v := range want {
		expected[sampleKey{"active_workers", c, ""}] = v.active
		expected[sampleKey{"max_concurrent_reconciles", c, ""}] = v.workers
		expected[sampleKey{"reconcile_errors_total", c, ""}] = v.failures
		expected[sampleKey{"terminal_reconcile_errors_total", c, ""}] = v.terminal
		expected[sampleKey{"reconcile_timeouts_total", c, ""}] = v.timeouts
		expected[sampleKey{"reconcile_total", c, "success"}] = v.success
		expected[sampleKey{"reconcile_total", c, "error"}] = v.failures
		expected[sampleKey{"reconcile_total", c, "requeue_after"}] = v.delayed
		expected[sampleKey{"reconcile_total", c, "requeue"}] = v.requeue
		expected[sampleKey{"reconcile_time_seconds", c, ""}] = v.success + v.failures + v.delayed + v.requeue
		if !v.typed {
			expected[sampleKey{"mirror_reconcile_total", c, "success"}] = v.success + v.delayed + v.requeue
			expected[sampleKey{"mirror_reconcile_total", c, "error"}] = v.failures
			expected[sampleKey{"mirror_active_workers", c, ""}] = v.active
		}
	}
	got := map[sampleKey]float64{}
	times := map[string]runtimeDuration{}
	for name, kind := range map[string]string{
		"reconcile_total": "COUNTER", "reconcile_errors_total": "COUNTER", "terminal_reconcile_errors_total": "COUNTER",
		"reconcile_timeouts_total": "COUNTER",
		"active_workers":           "GAUGE", "max_concurrent_reconciles": "GAUGE", "reconcile_time_seconds": "HISTOGRAM",
		"mirror_reconcile_total": "COUNTER", "mirror_active_workers": "GAUGE",
	} {
		full := name
		if !strings.HasPrefix(name, "mirror_") {
			full = prefix + name
		}
		f := families[full]
		if f == nil || f.GetHelp() == "" || f.GetType().String() != kind {
			t.Fatalf("missing family, HELP or %s TYPE for %s", kind, full)
		}
		for _, m := range f.Metric {
			k := sampleKey{name: name}
			for _, l := range m.Label {
				switch l.GetName() {
				case "controller":
					k.controller = l.GetValue()
				case "result":
					k.result = l.GetValue()
				default:
					t.Fatalf("unexpected label %q on %s", l.GetName(), name)
				}
				if l.GetValue() == "" {
					t.Fatalf("empty label on %s", name)
				}
			}
			if _, ok := expected[k]; !ok {
				t.Fatalf("unexpected series %v", k)
			}
			if _, ok := got[k]; ok {
				t.Fatalf("duplicate series %v", k)
			}
			switch kind {
			case "COUNTER":
				got[k] = m.GetCounter().GetValue()
			case "GAUGE":
				got[k] = m.GetGauge().GetValue()
			case "HISTOGRAM":
				hist := m.GetHistogram()
				if hist == nil || hist.SampleCount == nil || hist.SampleSum == nil || len(hist.Bucket) != len(reconcileBounds) {
					t.Fatalf("incomplete classic duration histogram for %s: %v", k.controller, hist)
				}
				h := runtimeDuration{count: hist.GetSampleCount(), seconds: hist.GetSampleSum()}
				if h.seconds < 0 || math.IsNaN(h.seconds) || math.IsInf(h.seconds, 0) || h.count == 0 && h.seconds != 0 {
					t.Fatalf("invalid duration sum %v", h)
				}
				for i, b := range hist.Bucket {
					h.buckets[i] = b.GetCumulativeCount()
					if b.GetUpperBound() != reconcileBounds[i] || b.CumulativeCount == nil || i > 0 && h.buckets[i] < h.buckets[i-1] {
						t.Fatalf("bad bucket %d for %s: %v", i, k.controller, hist)
					}
				}
				if h.buckets[len(h.buckets)-1] != h.count {
					t.Fatalf("+Inf differs from count: %+v", h)
				}
				times[k.controller] = h
				got[k] = float64(h.count)
			}
		}
	}
	// Absolute totals are known only at held barriers. Related counters
	// and gauges must agree within every scrape, even during completions.
	if len(got) != len(expected) || stable && !reflect.DeepEqual(got, expected) {
		t.Fatalf("runtime metrics %v, want %v", got, expected)
	}
	for c := range want {
		result := func(s string) float64 { return got[sampleKey{"reconcile_total", c, s}] }
		ok := result("success") + result("requeue_after") + result("requeue")
		failed := result("error")
		if !want[c].typed && (got[sampleKey{"mirror_reconcile_total", c, "success"}] != ok ||
			got[sampleKey{"mirror_reconcile_total", c, "error"}] != failed ||
			got[sampleKey{"mirror_active_workers", c, ""}] != got[sampleKey{"active_workers", c, ""}]) {
			t.Fatalf("inconsistent legacy results within one scrape for %s: %v", c, got)
		}
		if got[sampleKey{"reconcile_errors_total", c, ""}] != failed ||
			got[sampleKey{"terminal_reconcile_errors_total", c, ""}] > failed ||
			got[sampleKey{"reconcile_timeouts_total", c, ""}] > ok+failed ||
			float64(times[c].count) != ok+failed {
			t.Fatalf("inconsistent results within one scrape for %s: %v", c, got)
		}
	}
	return times
}

func observedRequests(t *testing.T, binary, args string) (*reconcileAPI, string) {
	t.Helper()
	var address string
	q := startScripted(t, binary, func(s *httptest.Server) []string {
		s.Start()
		l := loopback(t)
		defer l.Close()
		address = l.Addr().String()
		return append([]string{"requests", strings.TrimPrefix(s.URL, "http://127.0.0.1:"), personVersion, "Person", "dev",
			"--watch", metricsFlag + address}, strings.Fields(args)...)
	})
	a := &reconcileAPI{queueAPI: q}
	a.discover("/apis/lab.example/v1", groupDiscovery, people)
	return a, address
}

func checkRequestMetrics(t *testing.T, address string, counts runtimeCounts, retries float64) {
	t.Helper()
	counts.workers = 1
	managerMetrics(t, address, 1, map[string]controllerSamples{"requests": {
		ready: 1, success: counts.success + counts.requeue, errors: counts.failures, retries: retries,
	}})
	readRuntimeMetrics(address).parse(t, map[string]runtimeCounts{"requests": counts}, true)
}

func TestControllerRuntimeMetrics(t *testing.T) {
	binary := clientBinary(t)
	const discovery = "/apis/lab.example/v1"
	const reader = "--controller=reader,lab.example/v1,Person,dev,requests"
	t.Run("mixed-results", func(t *testing.T) {
		a, _, address := observedManager(t, binary, reader+" "+prodController+sharedFlags+" --workers=2 --verify-after-ms=100 --max-attempts=2", true)
		legacy := map[string]controllerSamples{"reader": {}, "prod-sync": {}}
		expected := map[string]runtimeCounts{"reader": {workers: 2}, "prod-sync": {workers: 2}}
		check := func() map[string]runtimeDuration {
			t.Helper()
			managerMetrics(t, address, 1, legacy)
			return readRuntimeMetrics(address).parse(t, expected, true)
		}
		first := a.expect("GET", discovery, nil)
		check()
		io.WriteString(first.ResponseWriter, groupDiscovery)
		close(first.done)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("dev"))
		prod := scopedPeople(a, "prod")
		prod.page("").ok(personList("prod"))
		streams := a.scopedWatches(map[string]watchScope{"dev": {people, false}, "prod": {prodPeople, true}})
		read, write := streams["dev"], streams["prod"]
		legacy["reader"] = controllerSamples{ready: 1, active: 1}
		legacy["prod-sync"] = controllerSamples{ready: 1}
		expected["reader"] = runtimeCounts{workers: 2, active: 1}
		start := time.Now()
		read.sendEvent("ADDED", ownerRoot("held"))
		held := a.get("held")
		check()
		time.Sleep(140 * time.Millisecond)
		held.reject(404)
		legacy["reader"] = controllerSamples{ready: 1, success: 1}
		expected["reader"] = runtimeCounts{workers: 2, success: 1}
		h := check()["reader"]
		upper := time.Since(start).Seconds() + 0.1
		if h.seconds < 0.125 || h.seconds > upper {
			t.Fatalf("measured %g seconds for 140ms hold with total bound %g", h.seconds, upper)
		}
		for i, le := range reconcileBounds {
			if le <= 0.1 && h.buckets[i] != 0 || le >= upper && h.buckets[i] != 1 {
				t.Fatalf("incorrect duration bucket le=%g: %+v", le, h)
			}
		}
		read.sendEvent("ADDED", ownerRoot("terminal"))
		a.get("terminal").reject(400)
		legacy["reader"] = controllerSamples{ready: 1, success: 1, errors: 1}
		expected["reader"] = runtimeCounts{workers: 2, success: 1, failures: 1, terminal: 1}
		check()["reader"].follows(t, h)

		before := repairTarget("prod")
		write.sendEvent("ADDED", before)
		prod.patch("kai", "2", object{key: privateMessage}).reject(409)
		retry := prod.get("kai")
		expected["prod-sync"] = runtimeCounts{workers: 2, active: 1, failures: 1}
		legacy["prod-sync"] = controllerSamples{ready: 1, active: 1, errors: 1, retries: 1}
		check()
		retry.ok(before)
		prod.patch("kai", "2", object{key: privateMessage}).ok(before)
		verify := prod.get("kai")
		// A successful post-write requeue is a legacy success, but the
		// upstream result remains requeue_after until the next attempt.
		expected["prod-sync"] = runtimeCounts{workers: 2, active: 1, failures: 1, delayed: 1}
		legacy["prod-sync"] = controllerSamples{ready: 1, active: 1, errors: 1, retries: 1, patches: 1, success: 1}
		check()
		verify.reject(404)
		expected["prod-sync"] = runtimeCounts{workers: 2, success: 1, failures: 1, delayed: 1}
		legacy["prod-sync"] = controllerSamples{ready: 1, errors: 1, retries: 1, patches: 1, success: 2}
		check()
		stopManager(a, syscall.SIGTERM, read, write)
	})

	t.Run("requests-terminal-versus-exhausted", func(t *testing.T) {
		a, address := observedRequests(t, binary, "--max-attempts=2 --retry-base-ms=20")
		a.expect("GET", people, nil).ok(personList("root"))
		w := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
		w.sendEvent("ADDED", ownerRoot("bad"))
		a.get("bad").reject(400)
		w.sendEvent("ADDED", ownerRoot("unavailable"))
		for range 2 {
			a.get("unavailable").reject(503)
		}
		w.sendEvent("ADDED", ownerRoot("peer"))
		a.get("peer").reject(404)
		managerMetrics(t, address, 1, map[string]controllerSamples{"requests": {ready: 1, success: 1, errors: 3, retries: 1}})
		readRuntimeMetrics(address).parse(t, map[string]runtimeCounts{"requests": {workers: 1, success: 1, failures: 3, terminal: 1}}, true)
		stopManager(a, syscall.SIGTERM, w)
		if readRuntimeMetrics(address).err == nil {
			t.Fatal("metrics still serving after shutdown")
		}
	})
	t.Run("concurrent-scrapes", func(t *testing.T) {
		const workers = 4
		a, _, address := observedManager(t, binary, reader+sharedFlags+" --workers=4", false)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("root"))
		w := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
		var previous runtimeDuration
		for batch := range 6 {
			held := make([]request, workers)
			for i := range held {
				name := fmt.Sprintf("job-%d-%d", batch, i)
				w.sendEvent("ADDED", ownerRoot(name))
				held[i] = a.get(name)
			}
			completed := float64(batch * workers)
			want := map[string]runtimeCounts{"reader": {workers: workers, active: workers, success: completed}}
			managerMetrics(t, address, 1, map[string]controllerSamples{"reader": {ready: 1, active: workers, success: completed}})
			active := readRuntimeMetrics(address).parse(t, want, true)["reader"]
			active.follows(t, previous)
			// Scrape simultaneously with completions. Neither racing scrape
			// may precede the active barrier or exceed the next stable snapshot.
			samples := make(chan metricsResponse, 2)
			go func() { samples <- readRuntimeMetrics(address) }()
			for i, r := range held {
				if i == 2 {
					go func() { samples <- readRuntimeMetrics(address) }()
				}
				r.reject(404)
			}
			left, right := (<-samples).parse(t, want, false)["reader"], (<-samples).parse(t, want, false)["reader"]
			left.follows(t, active)
			right.follows(t, active)
			completed += workers
			managerMetrics(t, address, 1, map[string]controllerSamples{"reader": {ready: 1, success: completed}})
			want["reader"] = runtimeCounts{workers: workers, success: completed}
			previous = readRuntimeMetrics(address).parse(t, want, true)["reader"]
			previous.follows(t, left)
			previous.follows(t, right)
		}
		stopManager(a, syscall.SIGTERM, w)
	})
}
