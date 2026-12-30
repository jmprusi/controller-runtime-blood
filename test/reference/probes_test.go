package main

import (
	"net/http/httptest"
	"testing"
)

func TestManagerProgrammaticChecks(t *testing.T) {
	var manager Manager
	called := 0
	ready := func(s ProbeStatus) bool {
		called++
		status, ok := s.Controller("work")
		_, unknown := s.Controller("other")
		return ok && !unknown && s.Leader && status.Synced && status.Active == 0 && status.Success > status.Errors
	}
	if err := manager.AddReadyzCheck("work", ready); err != nil {
		t.Fatal(err)
	}
	if err := manager.AddHealthzCheck("work", func(s ProbeStatus) bool { return s.Pending == 0 }); err != nil {
		t.Fatal(err)
	}
	if manager.AddReadyzCheck("work", ready) == nil || manager.AddHealthzCheck("bad/name", ready) == nil || manager.AddReadyzCheck("empty", nil) == nil {
		t.Fatal("duplicate, invalid or nil checks accepted")
	}
	state := &lifecycle{checks: manager.checks, all: 1, controllers: []controllerMetrics{{name: "work"}}}
	handler := diagnostics{state: state, probes: true}
	expect := func(path string, code int, body string) {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != code || w.Body.String() != body {
			t.Fatalf("%s: %d %q", path, w.Code, w.Body.String())
		}
	}
	expect("/readyz?verbose", 503, "[-]work failed\nnot ready\n")
	expect("/healthz/work", 200, "ok\n")
	expect("/readyz/%77ork", 404, "404 page not found\n")
	expect("/readyz/missing", 404, "404 page not found\n")
	if called != 1 {
		t.Fatalf("ran unrelated check %d times", called)
	}
	state.setReady(0, true)
	state.controllers[0].success.Add(1)
	state.leader.Store(1)
	state.pending.Store(1)
	expect("/readyz/work", 200, "ok\n")
	expect("/readyz", 503, "not ready\n")
	expect("/healthz?verbose=1", 503, "[-]work failed\nnot healthy\n")
	state.pending.Store(0)
	expect("/readyz", 200, "ok\n")
	state.controllers[0].failures.Add(1)
	expect("/readyz/work", 503, "not ready\n")
}
