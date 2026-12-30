package main

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRESTHistogramOptions(t *testing.T) {
	var m Manager
	flags, err := managerFlags(&m, []string{"--metrics-bind-address=127.0.0.1:8080", "--rest-metrics=response-size,duration", "--watch"})
	if err != nil || len(flags) != 1 || m.RESTMetrics != (RESTMetricOptions{ResponseSize: true, Duration: true}) {
		t.Fatalf("bad histogram flags: %v, %v", flags, err)
	}
	for _, value := range []string{"", "Duration", "rate", "duration,", "duration, duration", "duration,duration", "response-size,request-size,request-size"} {
		var opts RESTMetricOptions
		if err := opts.parse(value); err == nil || opts != (RESTMetricOptions{}) {
			t.Fatalf("invalid value %q", value)
		}
	}
	if err := m.RESTMetrics.parse("request-size"); err == nil {
		t.Fatal("duplicate flag")
	}
}

func TestRESTHistogramAttempts(t *testing.T) {
	metrics := &restClientMetrics{options: RESTMetricOptions{Duration: true, RequestSize: true, ResponseSize: true}}
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		switch req.Method {
		case "PATCH":
			return &http.Response{StatusCode: 409, Body: io.NopCloser(strings.NewReader(strings.Repeat("x", 257)))}, nil
		case "PUT":
			return nil, errors.New("private transport error")
		case "DELETE":
			return &http.Response{StatusCode: 404, Body: http.NoBody}, nil
		case "POST":
			return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
		}
		return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
	}).api
	api.base = "https://test:6443/prefix"
	api.rest = metrics
	_, err := api.call(t.Context(), "GET", "/watch", "", nil, func(io.Reader) error { return nil })
	if err != nil || strings.Contains(restScrape(metrics), "rest_client_request_") || strings.Contains(restScrape(metrics), "rest_client_response_") {
		t.Fatal("stream allocated duration or payload histogram")
	}
	for _, method := range []string{"DELETE", "POST", "PUT", "PATCH"} {
		_, _ = api.call(t.Context(), method, "/sensitive", "application/json", []byte(strings.Repeat("x", 64)), nil)
	}
	scrape := restScrape(metrics)
	for _, line := range []string{
		`rest_client_request_size_bytes_bucket{host="test:6443",verb="PATCH",le="64"} 1`,
		`rest_client_request_duration_seconds_count{host="test:6443",verb="PUT"} 1`,
		`rest_client_request_size_bytes_sum{host="test:6443",verb="PUT"} 64`,
		`rest_client_response_size_bytes_bucket{host="test:6443",verb="PATCH",le="256"} 0`,
		`rest_client_response_size_bytes_bucket{host="test:6443",verb="PATCH",le="512"} 1`,
		`rest_client_response_size_bytes_sum{host="test:6443",verb="PATCH"} 257`,
		`rest_client_response_size_bytes_sum{host="test:6443",verb="POST"} 0`,
	} {
		if !strings.Contains(scrape, line+"\n") {
			t.Errorf("missing %s", line)
		}
	}
	for _, forbidden := range []string{
		"sensitive", "prefix", "private",
		`rest_client_response_size_bytes_count{host="test:6443",verb="PUT"}`,
		`rest_client_response_size_bytes_count{host="test:6443",verb="DELETE"}`,
	} {
		if strings.Contains(scrape, forbidden) {
			t.Errorf("unexpected %s", forbidden)
		}
	}
}

func TestRESTHistogramBucketsAndConcurrency(t *testing.T) {
	m := &restClientMetrics{options: RESTMetricOptions{Duration: true, RequestSize: true, ResponseSize: true}}
	req, err := http.NewRequest("GET", "https://[::1]:443/api", nil)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for i := range 80 {
				m.observeHeaders(req, &http.Response{StatusCode: 200}, 0)
				m.finish(req, time.Now(), 512)
				if i%10 == 0 {
					_ = restScrape(m)
				}
			}
		})
	}
	wg.Wait()
	key := restVerb{req.URL.Host, "GET"}
	if row := m.histograms[responseBytes][key]; row.sum != 320*512 || row.buckets[2] != 320 {
		t.Fatal(row)
	}
	for i, b := range restLatencyBounds {
		m.record(requestDuration, restVerb{"host", "GET"}, b)
		row := m.histograms[requestDuration][restVerb{"host", "GET"}]
		if row.buckets[i] != 1 {
			t.Errorf("wrong boundary: %d", b)
		}
	}
}
