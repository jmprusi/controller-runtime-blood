package conformance

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

const (
	restLatency  = "rest_client_request_duration_seconds"
	restLimiter  = "rest_client_rate_limiter_duration_seconds"
	restSent     = "rest_client_request_size_bytes"
	restReceived = "rest_client_response_size_bytes"
)

type restSeries struct{ family, verb string }

// Expected observations are exact decoded byte counts for sizes and lower
// bounds in milliseconds for durations. A missing key requires a lazy series.
type restObservations map[restSeries][]int

func (want restObservations) check(t *testing.T, addr, host string, total int) {
	t.Helper()
	want.checkWithRetries(t, addr, host, total, nil)
}

func (want restObservations) checkWithRetries(t *testing.T, addr, host string, total int, retries restCounts) {
	t.Helper()
	// controller-runtime v0.25.3 pkg/metrics/client_go_adapter.go.
	help := map[string]string{
		restLatency:  "Request latency in seconds. Broken down by verb and host.",
		restLimiter:  "Client side rate limiter latency in seconds. Broken down by verb, and host.",
		restSent:     "Request size in bytes. Broken down by verb and host.",
		restReceived: "Response size in bytes. Broken down by verb and host.",
	}
	byteBuckets := []float64{64, 256, 512, 1024, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216, math.Inf(1)}
	timeBuckets := []float64{0.005, 0.025, 0.1, 0.25, 0.5, 1, 2, 4, 8, 15, 30, 60, math.Inf(1)}
	until := time.Now().Add(time.Second)
	for {
		r := readRuntimeMetrics(addr)
		if r.err != nil {
			t.Fatal(r.err)
		}
		if bytes.Contains(r.body, []byte(privateMessage)) || bytes.Contains(r.body, []byte(fixtureSecret)) {
			t.Fatal("private value in metrics")
		}
		parser := expfmt.NewTextParser(model.LegacyValidation)
		families, err := parser.TextToMetricFamilies(bytes.NewReader(r.body))
		if err != nil {
			t.Fatal(err)
		}
		var attempts float64
		var retried restCounts
		seen := map[restSeries]uint64{}
		pending := false
		for name, f := range families {
			if !strings.HasPrefix(name, "rest_client_") {
				continue
			}
			if name == "rest_client_requests_total" {
				for _, m := range f.Metric {
					attempts += m.GetCounter().GetValue()
				}
				continue
			}
			if name == "rest_client_request_retries_total" {
				if retries == nil || f.GetType().String() != "COUNTER" || f.GetHelp() != "Number of request retries, partitioned by status code, verb, and host." {
					t.Fatalf("unexpected REST retry metric %s, type %s, help %q", name, f.GetType(), f.GetHelp())
				}
				retried = restCounts{}
				for _, m := range f.Metric {
					labels := map[string]string{}
					for _, l := range m.Label {
						labels[l.GetName()] = l.GetValue()
					}
					k := restResult{labels["code"], labels["host"], labels["verb"]}
					v := m.GetCounter().GetValue()
					if len(m.Label) != 3 || k.host != host || k.code == "" || k.method == "" || retried[k] != 0 || v < 1 || math.Trunc(v) != v || math.IsInf(v, 0) {
						t.Fatalf("invalid or duplicate retry sample %v", m)
					}
					retried[k] = v
				}
				continue
			}
			if help[name] == "" || f.GetHelp() != help[name] || f.GetType().String() != "HISTOGRAM" {
				t.Fatalf("unexpected REST family %s, type %s, help %q", name, f.GetType(), f.GetHelp())
			}
			bounds := byteBuckets
			duration := name == restLatency || name == restLimiter
			if duration {
				bounds = timeBuckets
			}
			for _, m := range f.Metric {
				labels := map[string]string{}
				for _, l := range m.Label {
					labels[l.GetName()] = l.GetValue()
				}
				key := restSeries{name, labels["verb"]}
				samples, ok := want[key]
				if !ok || len(m.Label) != 2 || labels["host"] != host || seen[key] != 0 {
					t.Fatalf("unexpected or repeated %s labels %v", name, m.Label)
				}
				h := m.GetHistogram()
				if h == nil || h.SampleCount == nil || h.SampleSum == nil || len(h.Bucket) != len(bounds) || h.GetSampleCount() == 0 {
					t.Fatalf("incomplete %v histogram %v", key, h)
				}
				count := h.GetSampleCount()
				seen[key] = count
				if count < uint64(len(samples)) {
					pending = true
					continue
				}
				var sum float64
				for _, v := range samples {
					sum += float64(v)
				}
				actual := h.GetSampleSum()
				if count != uint64(len(samples)) || math.IsNaN(actual) || math.IsInf(actual, 0) ||
					(!duration && actual != sum) || (duration && (actual < sum/1000 || actual > 10)) {
					t.Fatalf("%v count %d sum %g for observations %v", key, count, actual, samples)
				}
				var prev uint64
				for i, b := range h.Bucket {
					n := b.GetCumulativeCount()
					if b.GetUpperBound() != bounds[i] || b.CumulativeCount == nil || n < prev || n > count {
						t.Fatalf("invalid bucket for %v at %g: %v", key, bounds[i], b)
					}
					var atMost uint64
					for _, v := range samples {
						value := float64(v)
						if duration {
							value /= 1000
						}
						if value <= bounds[i] {
							atMost++
						}
					}
					if n > atMost || (!duration && n != atMost) {
						t.Fatalf("unexpected bucket for %v at %g: %d from %v", key, bounds[i], n, samples)
					}
					prev = n
				}
				if prev != count {
					t.Fatalf("%v +Inf bucket %d != count %d", key, prev, count)
				}
			}
		}
		if !pending && len(seen) == len(want) && attempts == float64(total) && reflect.DeepEqual(retried, retries) {
			return
		}
		// Header flushes and final body reads may race the first scrape.
		if time.Now().After(until) {
			t.Fatalf("REST samples %v (%v attempts, retries %v), want %v (%d attempts, retries %v)", seen, attempts, retried, want, total, retries)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRESTClientHistograms(t *testing.T) {
	binary := clientBinary(t)
	const (
		flag      = " --rest-metrics="
		all       = flag + "duration,request-size,response-size"
		discovery = "/apis/lab.example/v1"
	)
	encoded := func(t *testing.T, value object) int {
		t.Helper()
		b, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return len(b) + 1 // request.ok and gzipJSON use json.Encoder with a trailing LF.
	}
	for _, subset := range []string{"duration", "request-size", "response-size", "response-size,duration", "request-size,response-size", "duration,request-size"} {
		t.Run(subset, func(t *testing.T) {
			t.Parallel()
			a, addr := observedRequests(t, binary, flag+subset)
			page := a.expect("GET", people, nil)
			want := restObservations{}
			for _, m := range strings.Split(subset, ",") {
				switch m {
				case "duration":
					want[restSeries{restLatency, "GET"}] = []int{0}
				case "request-size":
					want[restSeries{restSent, "GET"}] = []int{0}
				case "response-size":
					want[restSeries{restReceived, "GET"}] = []int{len(groupDiscovery)}
				}
			}
			want.check(t, addr, page.Host, 1)
			stopManager(a, syscall.SIGTERM, page)
		})
	}
	t.Run("header-and-decoded-body", func(t *testing.T) {
		t.Parallel()
		a, _, addr := observedManager(t, binary, devController+" --watch --record-events --retry-base-ms=20"+all, false)
		d := a.expect("GET", discovery, nil)
		want := restObservations{}
		check := func(total int) { t.Helper(); want.check(t, addr, d.Host, total) }
		check(0)
		d.ResponseWriter.(http.Flusher).Flush()
		want[restSeries{restSent, "GET"}] = []int{0}
		check(1)
		time.Sleep(130 * time.Millisecond)
		check(1)
		io.WriteString(d.ResponseWriter, groupDiscovery)
		close(d.done)
		a.root = people
		list := personList("9")
		list["padding"] = strings.Repeat("x", 70000)
		a.page("").gzipJSON(t, list)
		a.watch("9").reject(503)
		w := a.watch("9")
		w.ResponseWriter.(http.Flusher).Flush()
		want[restSeries{restSent, "GET"}] = []int{0, 0}
		want[restSeries{restReceived, "GET"}] = []int{len(groupDiscovery), encoded(t, list)}
		want[restSeries{restLatency, "GET"}] = []int{110, 0}
		check(4)
		p := repairTarget("dev")
		w.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		conflict := a.patch("kai", "2", object{key: privateMessage})
		conflict.reject(409)
		a.get("kai").ok(p)
		patch := a.patch("kai", "2", object{key: privateMessage})
		patch.ok(p)
		event := a.expectEvent("dev-sync", "dev-sync", p)
		event.WriteHeader(http.StatusNoContent)
		close(event.done)
		want[restSeries{restSent, "GET"}] = []int{0, 0, 0, 0}
		want[restSeries{restReceived, "GET"}] = []int{len(groupDiscovery), encoded(t, list), encoded(t, p), encoded(t, p)}
		want[restSeries{restLatency, "GET"}] = []int{110, 0, 0, 0}
		want[restSeries{restSent, "PATCH"}] = []int{int(conflict.ContentLength), int(patch.ContentLength)}
		want[restSeries{restReceived, "PATCH"}] = []int{encoded(t, exchange{}.reject(409).response), encoded(t, p)}
		want[restSeries{restLatency, "PATCH"}] = []int{0, 0}
		want[restSeries{restSent, "POST"}] = []int{int(event.ContentLength)}
		want[restSeries{restReceived, "POST"}] = []int{0}
		want[restSeries{restLatency, "POST"}] = []int{0}
		check(9)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("errors-and-incomplete-responses", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, "--max-attempts=4 --retry-base-ms=20"+all)
		list := personList("9")
		page := a.expect("GET", people, nil)
		page.ResponseWriter.Header().Set("Connection", "close")
		page.ok(list)
		w := a.scopedWatches(map[string]watchScope{"9": {people, false}})["9"]
		w.sendEvent("ADDED", ownerRoot("kai"))
		// First disconnect before headers, then truncate a declared body.
		// Neither contributes to the response-size histogram.
		first := a.get("kai")
		conn, _, err := first.ResponseWriter.(http.Hijacker).Hijack()
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
		close(first.done)
		second := a.get("kai")
		second.ResponseWriter.Header().Set("Content-Length", "1000")
		io.WriteString(second.ResponseWriter, "{")
		close(second.done)
		// Malformed but complete JSON counts. Empty unsuccessful bodies do not.
		third := a.get("kai")
		io.WriteString(third.ResponseWriter, "{")
		close(third.done)
		fourth := a.get("kai")
		fourth.WriteHeader(http.StatusNotFound)
		close(fourth.done)
		want := restObservations{
			{restLatency, "GET"}:  {0, 0, 0, 0, 0, 0},
			{restSent, "GET"}:     {0, 0, 0, 0, 0, 0},
			{restReceived, "GET"}: {len(groupDiscovery), encoded(t, list), 1},
		}
		want.check(t, addr, page.Host, 7)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("http2-watch-list", func(t *testing.T) {
		f := newRotationCases(t)
		l := loopback(t)
		addr := l.Addr().String()
		l.Close()
		a := f.start(t, "manager "+devController+sharedFlags+" --watch-list --http2 "+metricsFlag+addr+all, "direct")
		a.discover(discovery, groupDiscovery, people)
		q := url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "sendInitialEvents": {"true"}, "resourceVersionMatch": {"NotOlderThan"}, "labelSelector": {label + "=true"}}
		a.expect("GET", people, q).reject(422)
		list := personList("9")
		page := a.page("")
		page.gzipJSON(t, list)
		w := a.watch("9")
		w.ResponseWriter.(http.Flusher).Flush()
		want := restObservations{
			{restLatency, "GET"}:  {0, 0},
			{restSent, "GET"}:     {0, 0},
			{restReceived, "GET"}: {len(groupDiscovery), encoded(t, list)},
		}
		want.check(t, addr, page.Host, 4)
		stopManager(a.reconcileAPI, syscall.SIGTERM, w)
	})
	for name, flags := range map[string]string{
		"empty": flag, "unknown": flag + "latency", "case": flag + "Duration", "absent": " --rest-metrics",
		"leading-empty": flag + ",duration", "trailing-empty": flag + "duration,", "middle-empty": flag + "duration,,request-size",
		"duplicate-member": flag + "duration,response-size,duration", "duplicate-flag": flag + "duration" + flag + "request-size",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			a, _, _ := observedManager(t, binary, devController+" --watch"+flags, false)
			a.finish(true)
		})
	}
	t.Run("invalid-space", func(t *testing.T) {
		// Pass the value as one argument so a whitespace-tolerant parser
		// can't inadvertently pass this test by rejecting a second flag.
		startScripted(t, binary, func(s *httptest.Server) []string {
			s.Start()
			l := loopback(t)
			defer l.Close()
			return []string{"manager", strings.TrimPrefix(s.URL, "http://127.0.0.1:"), devController,
				"--watch", metricsFlag + l.Addr().String(), "--rest-metrics=duration, response-size"}
		}).finish(true)
	})
	for name, opt := range map[string]string{"absent": "", "disabled": " " + metricsFlag + "0"} {
		t.Run("listener-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", devController+" --watch"+all+opt, false).finish(true)
		})
	}
}
