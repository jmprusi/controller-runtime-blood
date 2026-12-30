package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestAPIWatchRetryPolicy(t *testing.T) {
	for _, limit := range []string{"0", "-1", "+1", "1.5", "11", ""} {
		if _, err := parseOperation([]string{"watch", "v1", "Pod", "--api-watch-retries=" + limit}); err == nil {
			t.Errorf("accepted %q", limit)
		}
	}
	var m Manager
	if _, err := managerFlags(&m, []string{"--api-watch-retries=1", "--api-max-retries=10"}); err != nil || m.APIWatchRetries != 1 || m.APIMaxRetries != 10 {
		t.Fatal(err)
	}
	if _, err := managerFlags(&m, []string{"--api-watch-retries=2"}); err == nil {
		t.Fatal("replaced existing policy")
	}
}

func TestAPIWatchRetryAtHeaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const path = "/api/v1/configmaps?watch=true&resourceVersion=rv%2F123"
		n := 0
		api := subresourceClient(func(req *http.Request) (*http.Response, error) {
			if req.URL.RequestURI() != path || req.Header.Get("Accept") != metadataAccept {
				t.Fatal("changed original watch request")
			}
			n++
			code := 429
			if n == 3 {
				code = 200
			}
			return &http.Response{StatusCode: code, Header: http.Header{"Retry-After": {"0"}}, Body: http.NoBody}, nil
		}).api
		api.watchRetries = 4
		api.base = "https://api:443"
		api.rate, _ = newAPIRate(1, 1)
		api.rest = &restClientMetrics{options: RESTMetricOptions{Retries: true, RequestSize: true, ResponseSize: true, Duration: true, RateLimiter: true}}
		opened := 0
		start := time.Now()
		err := api.watchAttempt(context.Background(), path, metadataAccept, func(io.Reader) error {
			opened++
			return io.ErrUnexpectedEOF
		})
		if err == nil || opened != 1 || n != 3 || time.Since(start) != time.Second {
			t.Fatalf("watch attempts=%d opened=%d duration=%v err=%v", n, opened, time.Since(start), err)
		}
		got := restScrape(api.rest)
		for _, want := range []string{
			`rest_client_request_retries_total{code="429",host="api:443",verb="GET"} 1`,
			`rest_client_request_retries_total{code="200",host="api:443",verb="GET"} 1`,
			`rest_client_requests_total{code="429",host="api:443",method="GET"} 2`,
			`rest_client_rate_limiter_duration_seconds_count{host="api:443",verb="GET"} 2`,
			`rest_client_rate_limiter_duration_seconds_sum{host="api:443",verb="GET"} 1`,
		} {
			if !strings.Contains(got, want+"\n") {
				t.Fatal("missing", want)
			}
		}
		for _, bad := range []string{"rest_client_request_duration", "rest_client_request_size", "rest_client_response_size"} {
			if strings.Contains(got, bad) {
				t.Fatal("watch recorded ordinary operation histogram", bad)
			}
		}
	})
}

func TestAPIWatchRetryInitialDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := 0
		api := subresourceClient(func(req *http.Request) (*http.Response, error) {
			n++
			return &http.Response{StatusCode: 503, Header: http.Header{"Retry-After": {"60"}}, Body: http.NoBody}, nil
		}).api
		api.watchRetries = 10
		start := time.Now()
		ctx, stop := context.WithTimeout(context.Background(), requestTimeout)
		defer stop()
		err := api.watchAttempt(ctx, "/api/v1/configmaps?watch=true&sendInitialEvents=true", "application/json", func(io.Reader) error { t.Fatal("opened rejected watch"); return nil })
		if !errors.Is(err, context.DeadlineExceeded) || n != 1 || time.Since(start) != requestTimeout {
			t.Fatalf("watch ignored initial deadline (%v, %d)", err, n)
		}
	})
}
