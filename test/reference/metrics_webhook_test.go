package main

import (
	"fmt"
	"strings"
	"sync"
	"testing"
)

func TestWebhookMetricPaths(t *testing.T) {
	for _, path := range []string{"", "/", "/healthz", "relative", "/../../x", "/x//y", "/x/./y",
		"/x/", "/x?token=foo", "/%2f", "/x\ny", "/a\"b", "/" + strings.Repeat("x", 256)} {
		if _, err := newWebhookMetrics([]string{path}, true); err == nil {
			t.Errorf("accepted invalid metric path %q", path)
		}
	}
	paths := make([]string, 32)
	for i := range paths {
		paths[i] = fmt.Sprintf("/api/foo.~-/route_%d", i)
	}
	for _, invalid := range [][]string{append(paths, "/extra"), {"/same", "/same"}} {
		if _, err := newWebhookMetrics(invalid, false); err == nil {
			t.Fatal("invalid metric paths accepted")
		}
	}
	m, err := newWebhookMetrics(paths, false)
	if err != nil || m != nil {
		t.Fatalf("allocated disabled metrics: %v", err)
	}
	if i, clock := m.begin("/api/foo.~-/route_0"); i >= 0 || !clock.IsZero() {
		t.Fatal("disabled metrics started timer")
	}
}

func TestWebhookMetricSnapshots(t *testing.T) {
	m, err := newWebhookMetrics([]string{"/admit", "/other"}, true)
	if err != nil {
		t.Fatal(err)
	}
	l := lifecycle{webhooks: m}
	scrape := func() string {
		var out strings.Builder
		l.metrics(&out)
		return out.String()
	}
	first, now := m.begin("/admit?token=hidden")
	if i, _ := m.begin("/unknown"); i >= 0 {
		t.Fatal("observed unknown path")
	}
	initial := scrape()
	if strings.Contains(initial, "hidden") || strings.Contains(initial, "webhook_latency_seconds") ||
		!strings.Contains(initial, `controller_runtime_webhook_requests_in_flight{webhook="/admit"} 1`) ||
		!strings.Contains(initial, `controller_runtime_webhook_requests_total{webhook="/other",code="500"} 0`) {
		t.Fatal(initial)
	}
	m.finish(first, now, 400)
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			for range 16 {
				i, start := m.begin("/admit")
				m.finish(i, start, 200)
				scrape()
			}
		})
	}
	group.Wait()
	final := scrape()
	for _, line := range []string{
		`webhook_requests_in_flight{webhook="/admit"} 0`,
		`webhook_requests_total{webhook="/admit",code="200"} 128`,
		`webhook_requests_total{webhook="/admit",code="400"} 1`,
		`webhook_latency_seconds_count{webhook="/admit"} 129`,
		`webhook_latency_seconds_bucket{webhook="/admit",le="+Inf"} 129`,
	} {
		if !strings.Contains(final, line) {
			t.Fatalf("missing %q", line)
		}
	}
	if strings.Contains(final, `webhook_latency_seconds_count{webhook="/other"}`) {
		t.Fatal("unobserved histogram")
	}
}
