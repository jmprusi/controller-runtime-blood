package main

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
)

func restScrape(m *restClientMetrics) string {
	var out bytes.Buffer
	(&lifecycle{rest: m}).metrics(&out)
	return out.String()
}

func TestRESTMetricsAttempts(t *testing.T) {
	var observed restClientMetrics
	if strings.Contains(restScrape(&observed), "rest_client_") {
		t.Fatal("unobserved series")
	}
	secret := errors.New("sensitive underlying transport failure")
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		switch req.Method {
		case "DELETE":
			return nil, secret
		case "POST":
			return &http.Response{StatusCode: 201, Body: io.NopCloser(strings.NewReader("invalid json"))}, nil
		case "PATCH":
			return &http.Response{StatusCode: 409, Body: io.NopCloser(strings.NewReader(`{"apiVersion":"v1","kind":"Status","status":"Failure","code":503}`))}, nil
		}
		return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
	}).api
	api.rest = &observed
	api.base = "https://example.test:7443/private-path"
	_, err := api.call(t.Context(), "GET", "/watch?token=hidden", "", nil, func(io.Reader) error {
		if !strings.Contains(restScrape(&observed), `rest_client_requests_total{code="200",host="example.test:7443",method="GET"} 1`) {
			t.Fatal("watch was not counted at headers")
		}
		return secret
	})
	if !errors.Is(err, secret) {
		t.Fatal(err)
	}
	for _, method := range []string{"DELETE", "POST", "PATCH"} {
		if _, err := api.call(t.Context(), method, "/anything", "", nil, nil); err == nil {
			t.Fatalf("expected %s error", method)
		}
	}
	text := restScrape(&observed)
	for _, series := range []string{
		`# TYPE rest_client_requests_total counter`,
		`rest_client_requests_total{code="200",host="example.test:7443",method="GET"} 1`,
		`rest_client_requests_total{code="<error>",host="example.test:7443",method="DELETE"} 1`,
		`rest_client_requests_total{code="201",host="example.test:7443",method="POST"} 1`,
		`rest_client_requests_total{code="409",host="example.test:7443",method="PATCH"} 1`,
	} {
		if !strings.Contains(text, series) {
			t.Errorf("missing series %s", series)
		}
	}
	for _, private := range []string{secret.Error(), "private-path", "hidden", "https://", "503"} {
		if strings.Contains(text, private) {
			t.Fatalf("exposed %s", private)
		}
	}
	if strings.Contains(restScrape(&restClientMetrics{}), "rest_client_") {
		t.Fatal("cross-manager visibility")
	}
}

func TestRESTMetricsSafeConcurrentScrapes(t *testing.T) {
	var metrics restClientMetrics
	req, err := http.NewRequest("GET", "https://[::1]:443/api", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp := &http.Response{StatusCode: 200}
	var workers sync.WaitGroup
	for range 4 {
		workers.Go(func() {
			for i := range 250 {
				metrics.observe(req, resp)
				if i%20 == 0 {
					_ = restScrape(&metrics)
				}
			}
		})
	}
	workers.Wait()
	req.Method = "UNTRUSTED"
	metrics.observe(req, resp)
	req.Method = "GET"
	req.URL.Host = "user:private@untrusted/url"
	metrics.observe(req, resp)
	text := restScrape(&metrics)
	if strings.Count(text, "rest_client_requests_total{") != 1 || !strings.Contains(text, `{code="200",host="[::1]:443",method="GET"} 1000`) {
		t.Fatal(text)
	}
}
