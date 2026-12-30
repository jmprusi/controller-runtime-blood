package main

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
)

// Route names come exclusively from trusted registration. Unknown URLs,
// query strings, and diagnostic routes never allocate time series.
type webhookMetrics struct {
	index map[string]int
	mu    sync.Mutex
	rows  []webhookSample
}

type webhookSample struct {
	path     string
	active   uint64
	requests map[int]uint64
	latency  queueHistogram
}

func validLiteralSegment(part string) bool {
	if part == "" || part == "." || part == ".." {
		return false
	}
	for _, r := range part {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("-._~", r)) {
			return false
		}
	}
	return true
}

func validLiteralPath(path string) bool {
	if !strings.HasPrefix(path, "/") {
		return false
	}
	for part := range strings.SplitSeq(path[1:], "/") {
		if !validLiteralSegment(part) {
			return false
		}
	}
	return true
}

func newWebhookMetrics(paths []string, enabled bool) (*webhookMetrics, error) {
	if len(paths) > 32 {
		return nil, fmt.Errorf("at most 32 webhook metric paths are supported")
	}
	for i, path := range paths {
		if !validWebhookPattern(path) || slices.Contains(paths[:i], path) {
			return nil, fmt.Errorf("expected unique webhook metric patterns")
		}
	}
	if len(paths) == 0 || !enabled {
		return nil, nil
	}
	m := &webhookMetrics{index: make(map[string]int, len(paths)), rows: make([]webhookSample, len(paths))}
	for i, path := range paths {
		m.index[path] = i
		m.rows[i] = webhookSample{path: path, requests: map[int]uint64{200: 0, 500: 0}}
	}
	return m, nil
}

func (m *webhookMetrics) begin(uri string) (int, time.Time) {
	if m != nil {
		path, _, _ := strings.Cut(uri, "?")
		if i, ok := m.index[path]; ok {
			start := time.Now()
			m.mu.Lock()
			m.rows[i].active++
			m.mu.Unlock()
			return i, start
		}
	}
	return -1, time.Time{}
}

func (m *webhookMetrics) finish(i int, start time.Time, code int) {
	if i < 0 {
		return
	}
	if code < 100 || code > 599 {
		code = 500
	}
	elapsed := time.Since(start)
	m.mu.Lock()
	defer m.mu.Unlock()
	s := &m.rows[i]
	s.active--
	s.requests[code]++
	s.latency.observe(elapsed)
}

func (m *webhookMetrics) write(w io.Writer, family func(string, string, string)) {
	if m == nil {
		return
	}
	m.mu.Lock()
	rows := slices.Clone(m.rows)
	for i := range rows {
		rows[i].requests = maps.Clone(rows[i].requests)
	}
	m.mu.Unlock()
	const prefix = "controller_runtime_webhook_"
	family(prefix+"requests_total", "counter", "Total number of admission requests by HTTP status code.")
	for _, row := range rows {
		for _, code := range slices.Sorted(maps.Keys(row.requests)) {
			fmt.Fprintf(w, prefix+"requests_total{webhook=%q,code=\"%d\"} %d\n", row.path, code, row.requests[code])
		}
	}
	family(prefix+"requests_in_flight", "gauge", "Current number of admission requests being served.")
	for _, row := range rows {
		fmt.Fprintf(w, prefix+"requests_in_flight{webhook=%q} %d\n", row.path, row.active)
	}
	// The upstream histogram vector is lazy, including its HELP/TYPE.
	first := true
	for _, row := range rows {
		if row.latency.counts == [13]uint64{} {
			continue
		}
		if first {
			family(prefix+"latency_seconds", "histogram", "Histogram of the latency of processing admission requests")
			first = false
		}
		row.latency.write(w, prefix+"latency_seconds", fmt.Sprintf("webhook=%q", row.path))
	}
}
