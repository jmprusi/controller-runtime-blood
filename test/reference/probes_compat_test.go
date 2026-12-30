package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/healthz"
)

func TestCompatProbeMatchesUpstream(t *testing.T) {
	state := &lifecycle{probeCompat: true}
	handler := diagnostics{state: state, probes: true}
	upstream := &healthz.Handler{}
	compare := func(path string) {
		t.Helper()
		expected, got := httptest.NewRecorder(), httptest.NewRecorder()
		upstream.ServeHTTP(expected, httptest.NewRequest("GET", path, nil))
		handler.ServeHTTP(got, httptest.NewRequest("GET", "/healthz"+path, nil))
		if got.Code != expected.Code || got.Body.String() != expected.Body.String() {
			t.Fatalf("%s got %d %q, upstream %d %q", path, got.Code, got.Body.String(), expected.Code, expected.Body.String())
		}
		if got.Header().Get("Content-Type") != "text/plain; charset=utf-8" || got.Header().Get("X-Content-Type-Options") != expected.Header().Get("X-Content-Type-Options") {
			t.Fatalf("%s probe headers %v, upstream %v", path, got.Header(), expected.Header())
		}
	}
	for _, path := range []string{"/", "/?verbose", "/ping", "/ping/", "/?verbose&exclude=ping", "/unknown"} {
		compare(path)
	}
	upstream.Checks = map[string]healthz.Checker{
		"z": healthz.Ping,
		"a": func(_ *http.Request) error { return errors.New("check failed") },
	}
	calls := 0
	state.checks.health = []namedCheck{
		{name: "z", check: func(ProbeStatus) bool { return true }},
		{name: "a", check: func(ProbeStatus) bool { calls++; return false }},
	}
	for _, path := range []string{"/?exclude=a", "/?verbose=false&exclude=%61&exclude=a", "/z/?verbose", "/ping", "/?exclude=a&exclude=z&exclude=nope&verbose"} {
		compare(path)
	}
	if calls != 0 {
		t.Fatalf("excluded checker ran %d times", calls)
	}
	for _, path := range []string{"/", "/?exclude=z", "/a?exclude=a", "/a/", "/?verbose&exclude=foo+bar"} {
		compare(path)
	}
	if calls != 5 {
		t.Fatalf("failed checker ran %d times", calls)
	}
}

func TestCompatProbeExclusionsAreRequestLocal(t *testing.T) {
	state := &lifecycle{probeCompat: true, all: 1}
	state.checks.ready = []namedCheck{{name: "cache-sync", check: func(ProbeStatus) bool { return false }}}
	handler := diagnostics{state: state, probes: true}
	check := func(target string, status int, body string) {
		t.Helper()
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequest("GET", "/readyz"+target, nil))
		if response.Code != status || response.Body.String() != body {
			t.Fatalf("got %d %q, want %d %q", response.Code, response.Body.String(), status, body)
		}
	}
	check("?exclude=cache-sync", 500, "[-]cache-sync failed: reason withheld\n[+]cache-sync excluded: ok\nhealthz check failed\n")
	state.setReady(0, true)
	check("?exclude=cache-sync", 200, "ok")
	check("?verbose&exclude=cache-sync&exclude=a%22b&exclude=%0a&exclude=bad%zz&exclude=%ff&exclude=z&exclude=z&exclude="+strings.Repeat("x", 254),
		200, "[+]cache-sync excluded: ok\nwarn: some health checks cannot be excluded: no matches for \"a\\\"b\",\"z\"\nhealthz check passed\n")
	check("", 500, "[-]cache-sync failed: reason withheld\nhealthz check failed\n")
}
