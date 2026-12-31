package main

import (
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

func TestProcessMetrics(t *testing.T) {
	d := diagnostics{state: &lifecycle{}, probes: true, metrics: true}
	scrape := func() float64 {
		t.Helper()
		w := httptest.NewRecorder()
		d.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if w.Code != http.StatusOK {
			t.Fatalf("scrape status %d", w.Code)
		}
		var process []string
		for line := range strings.SplitSeq(w.Body.String(), "\n") {
			if strings.HasPrefix(line, "process_") || strings.HasPrefix(line, "# HELP process_") || strings.HasPrefix(line, "# TYPE process_") {
				process = append(process, line)
			}
		}
		if len(process) != 6 {
			t.Fatalf("expected exactly two process families, got %d lines", len(process))
		}
		sample := func(offset int, name, kind, help string) float64 {
			t.Helper()
			if process[offset] != "# HELP "+name+" "+help || process[offset+1] != "# TYPE "+name+" "+kind {
				t.Fatalf("unexpected metadata for %s", name)
			}
			raw, ok := strings.CutPrefix(process[offset+2], name+" ")
			value, err := strconv.ParseFloat(raw, 64)
			if !ok || err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
				t.Fatalf("expected an unlabelled nonnegative sample for %s", name)
			}
			return value
		}
		cpu := sample(0, "process_cpu_seconds_total", "counter", "Total user and system CPU time spent in seconds.")
		rss := sample(3, "process_resident_memory_bytes", "gauge", "Resident memory size in bytes.")
		if rss == 0 || math.Trunc(rss) != rss {
			t.Fatal("expected current RSS in whole bytes")
		}
		return cpu
	}
	before := scrape()
	if scrape() < before {
		t.Fatal("process CPU counter decreased")
	}
}
