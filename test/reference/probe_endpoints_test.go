package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/healthz"
)

func TestProbeEndpointNames(t *testing.T) {
	for _, pair := range []probeEndpoints{{"invalid", ""}, {"/live/", ""}, {"/live//q", ""}, {"/../live", ""}, {"/metrics/sub", ""}, {"/readyz/ping", ""}, {"/a", "/a"}, {"/a/b", "/a"}, {"/a", "/a/b"}, {"/a/%3B", ""}, {"/" + strings.Repeat("x", 255), ""}} {
		m := Manager{LivenessEndpointName: pair.live, ReadinessEndpointName: pair.ready}
		if err := m.validateChecks(); err == nil {
			t.Errorf("accepted ambiguous probe names %+v", pair)
		}
	}
	for _, pair := range []probeEndpoints{{}, {"/healthz", "/healthz2"}, {"/k8s/Live._-~", "/k8s/Ready"}, {"/" + strings.Repeat("x", 254), ""}} {
		if err := pair.validate(); err != nil {
			t.Errorf("rejected %+v: %v", pair, err)
		}
	}
}

func TestProbeEndpointMethodsMatchUpstream(t *testing.T) {
	names := probeEndpoints{"/ops/live", "/ops/ready"}
	state := &lifecycle{probes: names, probeCompat: true}
	handler := diagnostics{state: state, probes: true, metrics: true}
	mux := http.NewServeMux()
	for _, root := range []string{names.live, names.ready} {
		h := http.StripPrefix(root, &healthz.Handler{})
		mux.Handle(root, h)
		mux.Handle(root+"/", h)
	}
	for _, method := range []string{"GET", "HEAD", "POST", "DELETE", "PUT", "PATCH", "OPTIONS", "CHECK-CACHE"} {
		for _, path := range []string{"/ops/ready", "/ops/live/ping", "/ops/live/?verbose&exclude=ping", "/ops/ready/ping/", "/ops/ready/other", "/healthz", "/ops/lively"} {
			serve := func(h http.Handler) *httptest.ResponseRecorder {
				req := httptest.NewRequest(method, path, strings.NewReader("ignored"))
				w := httptest.NewRecorder()
				h.ServeHTTP(w, req)
				return w
			}
			got, want := serve(handler), serve(mux)
			if got.Code != want.Code || got.Body.String() != want.Body.String() {
				t.Errorf("%s %s: got %d %q, upstream %d %q", method, path, got.Code, got.Body.String(), want.Code, want.Body.String())
			}
		}
	}
}

func TestProbeEndpointBounds(t *testing.T) {
	calls := 0
	state := &lifecycle{probeCompat: true}
	state.checks.health = []namedCheck{{name: "check", check: func(ProbeStatus) bool { calls++; return true }}}
	handler := diagnostics{state: state, probes: true, metrics: true}
	check := func(method, path string, n int, connection string, want int) {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(strings.Repeat("x", n)))
		req.Header.Set("Connection", connection)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != want {
			t.Errorf("%s %s got %d, want %d", method, path, w.Code, want)
		}
	}
	check("POST", "/healthz", probeBodyLimit, "", 200)
	check("CONNECT", "/healthz", 0, "", 405)
	check("POST", "/healthz", probeBodyLimit+1, "", 413)
	check("GET", "/healthz", 0, "Keep-Alive, UPgrade", 405)
	check("DELETE", "/metrics", 0, "", 405)
	check("GET", "/healthz//", 0, "", 404)
	check("GET", "/healthz/%63heck", 0, "", 404)
	if calls != 1 {
		t.Fatalf("ran checks %d times", calls)
	}
}
