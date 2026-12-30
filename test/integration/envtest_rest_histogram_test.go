//go:build envtest

package integration

import (
	"bytes"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"sync"
	"testing"

	dto "github.com/prometheus/client_model/go"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

const (
	restWait     = "rest_client_rate_limiter_duration_seconds"
	restTime     = "rest_client_request_duration_seconds"
	restSent     = "rest_client_request_size_bytes"
	restReceived = "rest_client_response_size_bytes"
)

var restBuckets = map[string][]float64{
	restWait:     {0.005, 0.025, 0.1, 0.25, 0.5, 1, 2, 4, 8, 15, 30, 60},
	restTime:     {0.005, 0.025, 0.1, 0.25, 0.5, 1, 2, 4, 8, 15, 30, 60},
	restSent:     {64, 256, 512, 1024, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216},
	restReceived: {64, 256, 512, 1024, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216},
}

type restSeries struct{ family, verb string }
type restDistribution struct {
	n       uint64
	sum     float64
	buckets [12]uint64
}

type restPayloads struct {
	sync.Mutex
	target       map[restSeries]restDistribution
	baseline     map[restSeries]restDistribution
	pendingWatch map[string]bool
}

func (p *restPayloads) record(t *testing.T, r *http.Response) {
	q := r.Request.URL.Query()
	if q.Get("watch") == "true" || q.Get("watch") == "1" {
		// The API can return 429 while the new CRD watch cache warms.
		// The first handshake is free. Before repeating the same watch
		// after Retry-After, client-go charges exactly one limiter wait.
		p.Lock()
		defer p.Unlock()
		key := r.Request.URL.RequestURI()
		if p.pendingWatch[key] {
			series := restSeries{restWait, r.Request.Method}
			m := p.target[series]
			m.n++
			p.target[series] = m
			delete(p.pendingWatch, key)
		}
		if retryableRESTResponse(r) {
			if p.pendingWatch == nil {
				p.pendingWatch = make(map[string]bool)
			}
			p.pendingWatch[key] = true
		}
		return
	}
	// These small fixtures ask the server for identity encoding so the
	// lengths observed here are the same lengths passed into both decoders.
	body, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
	_ = r.Body.Close()
	if err != nil || len(body) >= 8<<20 || r.Request.ContentLength < 0 || r.Header.Get("Content-Encoding") != "" {
		t.Errorf("unexpected bounded fixture transfer: size=%d, error=%v", len(body), err)
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	p.Lock()
	defer p.Unlock()
	for _, family := range []string{restTime, restWait, restSent, restReceived} {
		// A logical call measures one latency and the final reply body.
		// Limiter and request-size samples cover each attempt.
		if (family == restTime || family == restReceived) && retryableRESTResponse(r) {
			continue
		}
		key := restSeries{family, r.Request.Method}
		m := p.target[key]
		m.n++
		if family != restTime && family != restWait {
			value := float64(len(body))
			if family == restSent {
				value = float64(r.Request.ContentLength)
			}
			m.sum += value
			for i, le := range restBuckets[family] {
				if value <= le {
					m.buckets[i]++
				}
			}
		}
		p.target[key] = m
	}
}

func collectRESTDistributions(t *testing.T, dest map[restSeries]restDistribution, f *dto.MetricFamily, host string, baseline bool) {
	t.Helper()
	limits, ok := restBuckets[f.GetName()]
	if !ok {
		return
	}
	if f.GetType() != dto.MetricType_HISTOGRAM {
		t.Fatalf("wrong type for %s", f.GetName())
	}
	for _, m := range f.Metric {
		labels := map[string]string{}
		for _, l := range m.Label {
			labels[l.GetName()] = l.GetValue()
		}
		if len(m.Label) != 2 || labels["verb"] == "" || labels["host"] == "" {
			t.Fatal("unexpected REST histogram labels")
		}
		if labels["host"] != host {
			continue
		}
		key := restSeries{f.GetName(), labels["verb"]}
		if _, ok := dest[key]; ok {
			t.Fatalf("duplicate REST histogram %v", key)
		}
		h := m.GetHistogram()
		d := restDistribution{n: h.GetSampleCount(), sum: h.GetSampleSum()}
		if math.IsNaN(d.sum) || math.IsInf(d.sum, 0) || d.sum < 0 {
			t.Fatal("invalid REST histogram sum")
		}
		// Registry.Gather returns implicit +Inf, whereas a text scrape contains it.
		buckets := h.GetBucket()
		if len(buckets) == len(limits)+1 {
			last := buckets[len(limits)]
			if !math.IsInf(last.GetUpperBound(), 1) || last.GetCumulativeCount() != d.n {
				t.Fatal("invalid infinite bucket")
			}
			buckets = buckets[:len(limits)]
		} else if !baseline {
			t.Fatalf("missing +Inf for %s", f.GetName())
		}
		if len(buckets) != len(limits) {
			t.Fatalf("unexpected bucket count for %s", f.GetName())
		}
		var previous uint64
		for i, b := range buckets {
			if b.GetUpperBound() != limits[i] || b.GetCumulativeCount() > d.n || b.GetCumulativeCount() < previous {
				t.Fatalf("invalid bucket %d for %v", i, key)
			}
			d.buckets[i] = b.GetCumulativeCount()
			previous = d.buckets[i]
		}
		dest[key] = d
	}
}

func (p *restPayloads) matches(t *testing.T, families map[string]*dto.MetricFamily, host string) (bool, string) {
	t.Helper()
	actual := map[restSeries]restDistribution{}
	for name := range restBuckets {
		if f := families[name]; f != nil {
			collectRESTDistributions(t, actual, f, host, false)
		}
	}
	for key, m := range actual {
		prev := p.baseline[key]
		m.n -= prev.n
		m.sum -= prev.sum
		if m.n == 0 && prev.n != 0 {
			delete(actual, key)
			continue
		}
		for i, n := range prev.buckets {
			m.buckets[i] -= n
		}
		if key.family == restTime || key.family == restWait {
			if m.sum <= 0 {
				return false, "request time did not advance"
			}
			// Durations vary across processes. Check bounds, monotonicity,
			// count and a positive elapsed sum, never an exact time.
			m.sum = 0
			m.buckets = [12]uint64{}
		}
		actual[key] = m
	}
	p.Lock()
	defer p.Unlock()
	if maps.Equal(actual, p.target) {
		return true, ""
	}
	for k, m := range p.target {
		if actual[k] != m {
			return false, fmt.Sprintf("histogram %v: got %+v, want %+v", k, actual[k], m)
		}
	}
	return false, "unexpected histogram series"
}

func TestKubernetesRESTHistograms(t *testing.T) {
	crmetrics.RegisterRESTClientMetrics(crmetrics.MetricRequestLatency, crmetrics.MetricRequestSize, crmetrics.MetricResponseSize, crmetrics.MetricRateLimiterLatency)
	exerciseRESTMetrics(t, true, false)
}
