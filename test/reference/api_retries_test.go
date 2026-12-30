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

func TestAPIReadRetryPolicy(t *testing.T) {
	for _, hints := range [][]string{nil, {""}, {"0", "0"}, {"1, 0"}, {"+2"}, {"-1"}, {"1.25"}, {"Fri, 04 Mar 2022 18:34:11 GMT"}, {"61"}} {
		if _, ok := apiReadDelay(&http.Response{StatusCode: 429, Header: http.Header{"Retry-After": hints}}); ok {
			t.Fatalf("accepted hint %v", hints)
		}
	}
	for _, code := range []int{200, 403, 409, 410, 429, 499, 500, 599, 600} {
		delay, ok := apiReadDelay(&http.Response{StatusCode: code, Header: http.Header{"Retry-After": {"060"}}})
		if ok != (code == 429 || code == 500 || code == 599) || ok && delay != time.Minute {
			t.Fatalf("unexpected handling of %d: %s %t", code, delay, ok)
		}
	}
	base := &OperatorClient{api: &apiClient{}}
	for _, n := range []int{-1, 0, 11} {
		if _, err := base.WithAPIMaxRetries(n); err == nil {
			t.Fatalf("accepted limit %d", n)
		}
	}
	enabled, err := base.WithAPIMaxRetries(10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := enabled.WithAPIMaxRetries(1); err == nil || base.api.maxRetries != 0 {
		t.Fatal("replaced existing policy or modified base client")
	}
}

func TestAPIReadRetryMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const path = "/api/v1/configmaps?continue=next%2Fpage"
		n := 0
		base := subresourceClient(func(req *http.Request) (*http.Response, error) {
			if req.URL.RequestURI() != path || req.Header.Get("Accept") != "application/json" || req.Method != "GET" {
				t.Fatal("request changed during retry")
			}
			n++
			switch n {
			case 1:
				return &http.Response{StatusCode: 503, Header: http.Header{"Retry-After": {"0"}}, Body: io.NopCloser(strings.NewReader("unparsed"))}, nil
			case 2:
				return &http.Response{StatusCode: 429, Header: http.Header{"Retry-After": {"2"}}, Body: http.NoBody}, nil
			default:
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("{}"))}, nil
			}
		})
		limited, err := base.WithAPIRate(1, 1)
		if err != nil {
			t.Fatal(err)
		}
		retry, err := limited.WithAPIMaxRetries(2)
		if err != nil {
			t.Fatal(err)
		}
		api := retry.api
		api.base = "https://api:443"
		api.rest = &restClientMetrics{options: RESTMetricOptions{Retries: true, RequestSize: true, ResponseSize: true, Duration: true, RateLimiter: true}}
		start := time.Now()
		body, err := api.call(context.Background(), "GET", path, "", nil, nil)
		if elapsed := time.Since(start); err != nil || string(body) != "{}" || n != 3 || elapsed != 3*time.Second {
			t.Fatalf("wrong result %s %v after %v (%d requests)", body, err, elapsed, n)
		}
		got := restScrape(api.rest)
		for _, want := range []string{
			`rest_client_request_retries_total{code="429",host="api:443",verb="GET"} 1`,
			`rest_client_request_retries_total{code="200",host="api:443",verb="GET"} 1`,
			`rest_client_request_duration_seconds_sum{host="api:443",verb="GET"} 3`,
			`rest_client_request_duration_seconds_count{host="api:443",verb="GET"} 1`,
			`rest_client_request_size_bytes_count{host="api:443",verb="GET"} 3`,
			`rest_client_response_size_bytes_count{host="api:443",verb="GET"} 1`,
			`rest_client_response_size_bytes_sum{host="api:443",verb="GET"} 2`,
			`rest_client_rate_limiter_duration_seconds_sum{host="api:443",verb="GET"} 1`,
			`rest_client_rate_limiter_duration_seconds_count{host="api:443",verb="GET"} 3`,
		} {
			if !strings.Contains(got, want+"\n") {
				t.Fatal("missing", want)
			}
		}
		if strings.Contains(got, `rest_client_request_retries_total{code="503"`) {
			t.Fatal("first attempt counted as retry")
		}
	})
}

func TestAPIReadRetryCancellationAndExhaustion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := 0
		base := subresourceClient(func(req *http.Request) (*http.Response, error) {
			n++
			return &http.Response{StatusCode: 503, Header: http.Header{"Retry-After": {"60"}}, Body: http.NoBody}, nil
		})
		retry, err := base.WithAPIMaxRetries(1)
		if err != nil {
			t.Fatal(err)
		}
		ctx, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		if _, err := retry.api.call(ctx, "GET", "/api/v1", "", nil, nil); !errors.Is(err, context.DeadlineExceeded) || n != 1 {
			t.Fatalf("failed to cancel wait: %v, %d", err, n)
		}
		var apiErr *APIError
		_, err = retry.api.call(context.Background(), "GET", "/api/v1", "", nil, nil)
		if !errors.As(err, &apiErr) || apiErr.HTTPCode != 503 || apiErr.RetryAfter != time.Minute || n != 3 {
			t.Fatalf("failed to return final Status: %v, %d", err, n)
		}
	})
}
