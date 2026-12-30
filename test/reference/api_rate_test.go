package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestAPIRateOptions(t *testing.T) {
	if off, err := newAPIRate(0, 0); off != nil || err != nil {
		t.Fatal("default gate allocated")
	}
	for _, v := range [][2]int{{0, 1}, {-1, 2}, {1, -1}, {1, 100001}, {100001, 1}} {
		if _, err := newAPIRate(v[0], v[1]); err == nil {
			t.Fatalf("accepted %v", v)
		}
	}
	for _, flags := range [][]string{{"--api-qps=0"}, {"--api-qps=+4"}, {"--api-qps=1.5"}, {"--api-qps=4", "--api-qps=3"}, {"--api-burst=100001"}, {"--api-burst=2", "--api-burst=3"}} {
		var m Manager
		if _, err := managerFlags(&m, flags); err == nil {
			t.Fatalf("accepted manager %v", flags)
		}
		if _, err := parseOperation(append([]string{"openapi", "v1"}, flags...)); err == nil {
			t.Fatalf("accepted client %v", flags)
		}
	}
	var m Manager
	if rest, err := managerFlags(&m, []string{"--api-burst=100000", "--watch", "--api-qps=1"}); err != nil || m.APIBurst != 100000 || m.APIQPS != 1 || len(rest) != 1 {
		t.Fatalf("%v %v", rest, err)
	}
}

func TestAPIRateConcurrentClients(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := &OperatorClient{api: &apiClient{}}
		api, err := base.WithAPIRate(5, 3)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = api.WithAPIRate(2, 1); err == nil || base.api.rate != nil {
			t.Fatal("replaced existing rate or leaked view")
		}
		start := time.Now()
		var workers sync.WaitGroup
		for range 13 {
			worker := api.WithDiscoveryRefresh()
			workers.Go(func() {
				if err := worker.api.waitForAPI(context.Background()); err != nil {
					t.Error(err)
				}
			})
		}
		workers.Wait()
		if elapsed := time.Since(start); elapsed != 2*time.Second {
			t.Fatalf("unexpected concurrent elapsed %v", elapsed)
		}
		time.Sleep(time.Hour)
		start = time.Now()
		for range 4 {
			if err := api.api.waitForAPI(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		if elapsed := time.Since(start); elapsed != 200*time.Millisecond {
			t.Fatalf("unbounded refill %v", elapsed)
		}
	})
}

func TestAPIRateCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		base := subresourceClient(func(req *http.Request) (*http.Response, error) {
			if req.Method != "GET" {
				t.Fatal("cancelled mutation reached transport")
			}
			return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
		})
		c, err := base.WithAPIRate(1, 0)
		if err != nil {
			t.Fatal(err)
		}
		api := c.api
		api.base = "https://test:6443/prefix"
		api.rest = &restClientMetrics{options: RESTMetricOptions{Duration: true, RequestSize: true, ResponseSize: true}}
		ctx := context.Background()
		start := time.Now()
		if _, err := api.call(ctx, "GET", "/list", "", nil, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := api.call(ctx, "GET", "/watch", "", nil, func(io.Reader) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if time.Now() != start {
			t.Fatal("watch was throttled")
		}
		var group sync.WaitGroup
		for i := 1; i <= 3; i++ {
			worker, end := context.WithTimeout(ctx, time.Duration(i)*100*time.Millisecond)
			group.Go(func() {
				defer end()
				if _, err := api.call(worker, "PATCH", "/obj", "", []byte("{}"), nil); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("wrong mutation result: %v", err)
				}
			})
		}
		group.Wait()
		if elapsed := time.Since(start); elapsed != 300*time.Millisecond {
			t.Fatal(elapsed)
		}
		if _, err := api.call(ctx, "GET", "/next", "", nil, nil); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed != time.Second {
			t.Fatalf("cancelled attempts consumed tokens: %v", elapsed)
		}
		scrape := restScrape(api.rest)
		if !strings.Contains(scrape, `rest_client_request_duration_seconds_count{host="test:6443",verb="PATCH"} 3`) ||
			strings.Contains(scrape, `method="PATCH"`) || strings.Contains(scrape, `rest_client_request_size_bytes_count{host="test:6443",verb="PATCH"}`) {
			t.Fatalf("local wait counted as wire request: %s", scrape)
		}
	})
}

func TestAPIRateMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var options RESTMetricOptions
		if err := options.parse("rate-limiter"); err != nil || options != (RESTMetricOptions{RateLimiter: true}) {
			t.Fatal(options, err)
		}
		var duplicate RESTMetricOptions
		if duplicate.parse("rate-limiter,rate-limiter") == nil || duplicate.RateLimiter {
			t.Fatal("duplicate metric accepted")
		}
		rest := &restClientMetrics{options: options}
		client := &apiClient{rest: rest}
		req, err := http.NewRequestWithContext(context.Background(), "GET", "https://example.test:7443/private?secret=x", nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := client.waitForREST(req); err != nil || strings.Contains(restScrape(rest), "rest_client_rate_limiter") {
			t.Fatal("unthrottled request observed")
		}
		client.rate, err = newAPIRate(1, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := client.waitForREST(req); err != nil {
			t.Fatal(err)
		}
		limited, stop := context.WithTimeout(context.Background(), 25*time.Millisecond)
		defer stop()
		if err := client.waitForREST(req.WithContext(limited)); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected deadline, got %v", err)
		}
		if err := client.waitForREST(req); err != nil {
			t.Fatal(err)
		}
		report := restScrape(rest)
		for _, want := range []string{
			`# HELP rest_client_rate_limiter_duration_seconds Client side rate limiter latency in seconds. Broken down by verb, and host.`,
			`rest_client_rate_limiter_duration_seconds_bucket{host="example.test:7443",verb="GET",le="0.005"} 1`,
			`rest_client_rate_limiter_duration_seconds_bucket{host="example.test:7443",verb="GET",le="0.025"} 2`,
			`rest_client_rate_limiter_duration_seconds_bucket{host="example.test:7443",verb="GET",le="1"} 3`,
			`rest_client_rate_limiter_duration_seconds_count{host="example.test:7443",verb="GET"} 3`,
			`rest_client_rate_limiter_duration_seconds_sum{host="example.test:7443",verb="GET"} 1`,
		} {
			if !strings.Contains(report, want+"\n") {
				t.Fatalf("missing %q: %s", want, report)
			}
		}
		for _, bad := range []string{"private", "secret", "rest_client_request"} {
			if strings.Contains(report, bad) {
				t.Fatal(report)
			}
		}
	})
}
