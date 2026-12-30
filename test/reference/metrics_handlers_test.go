package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetricsHandlerRegistration(t *testing.T) {
	var m Manager
	if err := m.AddMetricsHandler("/status", nil); err == nil {
		t.Fatal("nil handler admitted")
	}
	if err := m.AddMetricsHandler("/status", metricsInfo); err != nil {
		t.Fatal(err)
	}
	if err := m.validateMetricsHandlers(); err == nil {
		t.Fatal("missing port accepted")
	}
	m.MetricsBindAddress = "127.0.0.1:1234"
	m.ReadinessEndpointName = "/status/ready"
	if err := m.validateMetricsHandlers(); err == nil {
		t.Fatal("late probe conflict ignored")
	}
	m.ReadinessEndpointName = "/ready"
	for _, path := range []string{"/status", "/status/a", "/ready/ping", "/healthz", "/metrics", "/metrics/counters", "/bad?name", "/a/%2F", "/../", "/", "/x//y"} {
		if err := m.AddMetricsHandler(path, metricsInfo); err == nil {
			t.Fatalf("admitted %q", path)
		}
	}
	for i := 1; i < 32; i++ {
		if err := m.AddMetricsHandler(fmt.Sprintf("/status%d", i), metricsInfo); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.AddMetricsHandler("/extra", metricsInfo); err == nil {
		t.Fatal("admitted too many handlers")
	}
	if err := m.validateMetricsHandlers(); err != nil {
		t.Fatal(err)
	}
}

func TestMetricsHandlerContext(t *testing.T) {
	m := Manager{}
	calls := 0
	if err := m.AddMetricsHandler("/diag/report", func(req MetricsRequest) MetricsResponse {
		calls++
		if req.Path != "/diag/report" || req.Method != "GET" || !req.Verbose || !req.Status.Leader || req.Status.CachesSynced {
			t.Error("wrong request context")
		}
		if strings.Contains(fmt.Sprintf("%+v", req), "sensitive") {
			t.Error("unsafe context")
		}
		return MetricsResponse{Code: 503, Body: "working"}
	}); err != nil {
		t.Fatal(err)
	}
	state := &lifecycle{metricsHandlers: m.metricsHandlers, all: 1, probeCompat: true}
	state.leader.Store(1)
	for _, tc := range []struct {
		path, method string
		metrics      bool
		code         int
	}{
		{"/diag/report", "GET", false, 404},
		{"/diag/report", "HEAD", true, 405},
		{"/diag/report", "POST", true, 405},
		{"/diag/%72eport", "GET", true, 404},
		{"/diag/report?quiet=sensitive&verbose=sensitive", "GET", true, 503},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader("sensitive"))
		req.Header.Set("Authorization", "Bearer sensitive")
		rec := httptest.NewRecorder()
		diagnostics{state: state, probes: true, metrics: tc.metrics}.ServeHTTP(rec, req)
		if rec.Code != tc.code {
			t.Fatalf("%s %s got %d", tc.method, tc.path, rec.Code)
		}
		if tc.code == 503 && (rec.Body.String() != "working" || rec.Header().Get("Content-Type") != "text/plain; charset=utf-8") {
			t.Fatal("incorrect plain-text reply")
		}
	}
	if calls != 1 {
		t.Fatalf("unexpected %d calls", calls)
	}
}
func TestMetricsHandlerResponse(t *testing.T) {
	valid := strings.Repeat("X", 64<<10)
	for _, handler := range []MetricsHandler{
		func(MetricsRequest) MetricsResponse { panic("sensitive") },
		func(MetricsRequest) MetricsResponse { return MetricsResponse{Code: 301, Body: "sensitive"} },
		func(MetricsRequest) MetricsResponse { return MetricsResponse{Code: 200, Body: valid + "x"} },
		func(MetricsRequest) MetricsResponse { return MetricsResponse{Code: 200, Body: "\xff"} },
		func(MetricsRequest) MetricsResponse {
			return MetricsResponse{Code: 200, Body: `{"x":"sensitive","x":false}`, JSON: true}
		},
		func(MetricsRequest) MetricsResponse {
			return MetricsResponse{Code: 200, Body: `"sensitive"`, JSON: true}
		},
	} {
		rec := httptest.NewRecorder()
		serveMetricsHandler(rec, handler, MetricsRequest{})
		if rec.Code != http.StatusInternalServerError || rec.Body.String() != "Internal Server Error\n" {
			t.Fatal("unsafe or malformed result escaped validation")
		}
	}
	rec := httptest.NewRecorder()
	serveMetricsHandler(rec, func(MetricsRequest) MetricsResponse { return MetricsResponse{Code: 200, Body: valid} }, MetricsRequest{})
	if rec.Code != 200 || rec.Body.String() != valid {
		t.Fatal("exactly bounded result rejected")
	}
}
