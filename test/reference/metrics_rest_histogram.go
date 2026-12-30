package main

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// RESTMetricOptions enables classic REST client histograms independently
// for this manager. The ordinary requests_total counter stays enabled.
type RESTMetricOptions struct {
	Duration     bool
	DNS          bool
	RequestSize  bool
	ResponseSize bool
	RateLimiter  bool
	Retries      bool
}

func (o *RESTMetricOptions) parse(text string) error {
	if *o != (RESTMetricOptions{}) {
		return fmt.Errorf("duplicate --rest-metrics")
	}
	var next RESTMetricOptions
	for name := range strings.SplitSeq(text, ",") {
		switch {
		case name == "dns" && !next.DNS:
			next.DNS = true
		case name == "duration" && !next.Duration:
			next.Duration = true
		case name == "request-size" && !next.RequestSize:
			next.RequestSize = true
		case name == "response-size" && !next.ResponseSize:
			next.ResponseSize = true
		case name == "rate-limiter" && !next.RateLimiter:
			next.RateLimiter = true
		case name == "retries" && !next.Retries:
			next.Retries = true
		default:
			return fmt.Errorf("expected unique REST metric names from duration,request-size,response-size,rate-limiter,retries,dns")
		}
	}
	*o = next
	return nil
}

const (
	requestDuration = iota
	requestBytes
	responseBytes
	rateLimiterDuration
	dnsDuration
)

// controller-runtime v0.25.3 pkg/metrics/client_go_adapter.go, with integer
// nanoseconds internally for unambiguous inclusive duration boundaries.
var restLatencyBounds = [...]uint64{5e6, 25e6, 100e6, 250e6, 500e6, 1e9, 2e9, 4e9, 8e9, 15e9, 30e9, 60e9}
var restSizeBounds = [...]uint64{64, 256, 512, 1024, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216}
var restFamilies = [...]struct{ name, help string }{
	{"rest_client_request_duration_seconds", "Request latency in seconds. Broken down by verb and host."},
	{"rest_client_request_size_bytes", "Request size in bytes. Broken down by verb and host."},
	{"rest_client_response_size_bytes", "Response size in bytes. Broken down by verb and host."},
	{"rest_client_rate_limiter_duration_seconds", "Client side rate limiter latency in seconds. Broken down by verb, and host."},
	{"rest_client_dns_resolution_duration_seconds", "DNS resolver latency in seconds. Broken down by host."},
}

type restVerb struct{ host, verb string }
type restHistogram struct {
	buckets [len(restLatencyBounds) + 1]uint64
	sum     float64
}

func restDuration(metric int) bool {
	return metric == requestDuration || metric == rateLimiterDuration || metric == dnsDuration
}

func restBounds(metric int) []uint64 {
	if restDuration(metric) {
		return restLatencyBounds[:]
	}
	return restSizeBounds[:]
}

// Call with the manager-local mutex held.
func (m *restClientMetrics) record(metric int, key restVerb, value uint64) {
	series := m.histograms[metric]
	if series == nil {
		series = make(map[restVerb]restHistogram)
		m.histograms[metric] = series
	}
	row := series[key]
	bounds := restBounds(metric)
	bucket := 0
	for bucket < len(bounds) && value > bounds[bucket] {
		bucket++
	}
	row.buckets[bucket]++
	if restDuration(metric) {
		row.sum += float64(value) / 1e9
	} else {
		row.sum += float64(value)
	}
	series[key] = row
}

// Like client-go tryThrottleWithInfo, publish immediately after Wait,
// including cancellation. A slow HTTP response must not delay the sample.
func (c *apiClient) waitForREST(req *http.Request) error {
	if c.rate == nil || c.rest == nil || !c.rest.options.RateLimiter || !validRESTLabels(req) {
		return c.waitForAPI(req.Context())
	}
	start := time.Now()
	err := c.waitForAPI(req.Context())
	elapsed := time.Since(start)
	c.rest.mu.Lock()
	c.rest.record(rateLimiterDuration, restVerb{req.URL.Host, req.Method}, uint64(elapsed))
	c.rest.mu.Unlock()
	return err
}

// Record completion before application-specific decoding. A failed transfer
// contributes latency, but only a complete body has a meaningful size.
func (m *restClientMetrics) finish(req *http.Request, start time.Time, size int) {
	if !m.options.Duration && (!m.options.ResponseSize || size < 0) || !validRESTLabels(req) {
		return
	}
	key := restVerb{req.URL.Host, req.Method}
	var elapsed time.Duration
	if m.options.Duration {
		elapsed = time.Since(start)
	}
	m.mu.Lock()
	if m.options.Duration {
		m.record(requestDuration, key, uint64(elapsed))
	}
	if m.options.ResponseSize && size >= 0 {
		m.record(responseBytes, key, uint64(size))
	}
	m.mu.Unlock()
}

func writeRESTHistogram(w io.Writer, family func(string, string, string), metric int, series map[restVerb]restHistogram) {
	f := restFamilies[metric]
	family(f.name, "histogram", f.help)
	bounds := restBounds(metric)
	for key, row := range series {
		labels := fmt.Sprintf("host=%q", key.host)
		if metric != dnsDuration {
			labels += fmt.Sprintf(",verb=%q", key.verb)
		}
		var count uint64
		for i, v := range bounds {
			count += row.buckets[i]
			if restDuration(metric) {
				fmt.Fprintf(w, "%s_bucket{%s,le=\"%g\"} %d\n", f.name, labels, float64(v)/1e9, count)
			} else {
				fmt.Fprintf(w, "%s_bucket{%s,le=\"%d\"} %d\n", f.name, labels, v, count)
			}
		}
		count += row.buckets[len(bounds)]
		fmt.Fprintf(w, "%s_bucket{%s,le=\"+Inf\"} %d\n", f.name, labels, count)
		fmt.Fprintf(w, "%s_sum{%s} %g\n", f.name, labels, row.sum)
		fmt.Fprintf(w, "%s_count{%s} %d\n", f.name, labels, count)
	}
}
