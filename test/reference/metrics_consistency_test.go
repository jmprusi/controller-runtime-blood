package main

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestConsistencyMetricsScope(t *testing.T) {
	store, reader := consistencyFixture(t)
	l := &lifecycle{consistency: &consistencyMetrics{}}
	store.progress.metrics = l.consistency
	exposition := func() string {
		var out strings.Builder
		l.metrics(&out)
		return out.String()
	}
	if _, err := reader.WithoutReadYourWrites().Get(readerResource, "absent"); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(exposition(), "consistency_wait") {
		t.Fatal("bypass registered a sample")
	}
	if _, err := reader.Revisions(readerResource, []string{"a", "b"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(reader.waitContext)
	cancel()
	if _, err := reader.attempt(ctx).List(readerResource, CacheQuery{}); err != context.Canceled {
		t.Fatalf("unexpected result on canceled context: %v", err)
	}
	got := exposition()
	if !strings.Contains(got, `_count{operation="get",result="success"} 2`+"\n") ||
		!strings.Contains(got, `_count{operation="list",result="error"} 1`+"\n") {
		t.Fatal(got)
	}
}

func TestConsistencyMetricsBuckets(t *testing.T) {
	m := &consistencyMetrics{}
	m.observe(false, 5*time.Millisecond, nil)
	m.observe(false, 5*time.Millisecond+1, nil)
	m.observe(false, 10*time.Second, nil)
	m.observe(false, 10*time.Second+1, nil)
	m.observe(true, 0, fmt.Errorf("wrapped: %w", context.DeadlineExceeded))
	var out strings.Builder
	(&lifecycle{consistency: m}).metrics(&out)
	for _, want := range []string{
		`_bucket{operation="get",result="success",le="0.005"} 1`,
		`_bucket{operation="get",result="success",le="0.01"} 2`,
		`_bucket{operation="get",result="success",le="10"} 3`,
		`_bucket{operation="get",result="success",le="+Inf"} 4`,
		`_count{operation="list",result="timeout"} 1`,
	} {
		if !strings.Contains(out.String(), want+"\n") {
			t.Fatalf("missing %s", want)
		}
	}
}
