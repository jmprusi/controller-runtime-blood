package conformance

import (
	"bytes"
	"encoding/json"
	"io"
	"syscall"
	"testing"
	"time"
)

// Projection reconciles a normal namespace/name request. Its managed typed
// worker has an opaque key which must never be serialized into a log line.
func TestTypedReconcileLogs(t *testing.T) {
	binary := clientBinary(t)
	const (
		enable     = "--log-reconciles"
		discovery  = "/apis/lab.example/v1"
		projection = "assignments"
		worker     = "assignments/typed"
		hidden     = "private-target.example"
		shard      = int64(9223372036854775807)
	)
	start := func(t *testing.T, options ...string) (*reconcileAPI, request, string) {
		t.Helper()
		slot := loopback(t)
		addr := slot.Addr().String()
		slot.Close()
		a := startLogged(t, binary, projection, "dev --watch --retry-base-ms=20 --max-attempts=2 "+metricsFlag+addr, options...)
		a.discover(discovery, assignmentDiscovery, configsPath)
		a.expect("GET", assignmentPath, nil).ok(assignmentList("start"))
		stream := a.scopedWatches(map[string]watchScope{"start": {assignmentPath, false}})["start"]
		return a, stream, addr
	}
	stop := func(a *reconcileAPI, stream request, addr string, roots, attempts, retries int) {
		a.t.Helper()
		queueMetrics(a.t, addr, map[string]queueProgress{
			projection: {adds: roots, taken: roots, done: roots},
			worker:     {adds: attempts, taken: attempts, done: attempts, retries: retries},
		})
		stopManager(a, syscall.SIGTERM, stream)
	}
	check := func(a *reconcileAPI, fields object, roots map[string]string, outcomes []string, parallel bool) {
		t := a.t
		t.Helper()
		if len(a.output) == 0 || a.output[len(a.output)-1] != '\n' {
			t.Fatal("missing newline-terminated logs")
		}
		if bytes.Contains(a.output, []byte(hidden)) || bytes.Contains(a.output, []byte("922337203685477580")) {
			t.Fatal("typed key exposed in logs")
		}
		type state struct {
			controller, name string
			app, finished    bool
		}
		attempts := map[string]*state{}
		active, high := 0, 0
		for line := range bytes.SplitSeq(a.output[:len(a.output)-1], []byte{'\n'}) {
			var record object
			if err := json.Unmarshal(line, &record); err != nil {
				t.Fatalf("invalid JSON log: %v", err)
			}
			id, _ := record["reconcileID"].(string)
			name, _ := record["name"].(string)
			controller, _ := record["controller"].(string)
			if id == "" || controller != worker && controller != projection {
				t.Fatal("invalid controller or missing ID")
			}
			event := record["event"]
			expected := object{"event": event, "controller": controller, "fields": fields, "reconcileID": id}
			if controller == projection {
				expected["namespace"], expected["name"] = "dev", name
			} else {
				expected["namespace"], expected["name"] = "", ""
			}
			task := attempts[id]
			if event == "start" {
				if task != nil {
					t.Fatal("attempt ID reused across callbacks")
				}
				attempts[id] = &state{controller: controller, name: name}
				if controller == worker {
					active++
					high = max(active, high)
				}
			} else {
				if task == nil || task.finished || task.controller != controller || task.name != name {
					t.Fatal("unmatched or out-of-order attempt log")
				}
				switch event {
				case "application":
					if controller != worker || task.app {
						t.Fatal("unexpected application record")
					}
					task.app = true
					expected["message"] = "assignment-reconcile"
				case "finish":
					task.finished = true
					outcome := roots[name]
					if controller == worker {
						active--
						if !task.app || len(outcomes) == 0 {
							t.Fatal("missing application or extra typed attempt")
						}
						outcome, outcomes = outcomes[0], outcomes[1:]
					} else {
						if outcome == "" {
							t.Fatalf("unexpected projection %s", name)
						}
						delete(roots, name)
					}
					elapsed, ok := record["elapsedNanos"].(float64)
					if !ok || elapsed < 0 || elapsed > float64(15*time.Second) || outcome == "timeout" && elapsed < float64(300*time.Millisecond) {
						t.Fatalf("invalid duration %v ns", elapsed)
					}
					expected["elapsedNanos"], expected["result"] = int64(elapsed), "error"
					if outcome == "success" {
						expected["result"] = "success"
					}
					expected["terminal"], expected["timedOut"] = outcome == "terminal", outcome == "timeout"
				default:
					t.Fatalf("unexpected event %v", event)
				}
			}
			encoded, err := json.Marshal(expected)
			if err != nil {
				t.Fatal(err)
			}
			checkClientJSON(t, line, string(encoded))
		}
		for _, task := range attempts {
			if !task.finished {
				t.Fatal("unfinished log pair")
			}
		}
		if len(roots) > 0 || len(outcomes) > 0 || parallel && high < 2 {
			t.Fatalf("missing logs for %d projections and %d typed attempts, peak active %d", len(roots), len(outcomes), high)
		}
	}
	t.Run("disabled", func(t *testing.T) {
		a, w, addr := start(t)
		w.sendEvent("ADDED", assignmentRoot("one", "1", hidden, shard))
		a.discover("/api/v1", coreDiscovery, configsPath)
		a.get(hidden).reject(404)
		stop(a, w, addr, 1, 1, 0)
		if len(a.output) != 0 {
			t.Fatal("typed logs emitted without flag")
		}
	})
	t.Run("timeout-retry-terminal", func(t *testing.T) {
		a, w, addr := start(t, enable, "--reconcile-timeout-ms=350", "--log-field=pool=alpha=1")
		w.sendEvent("ADDED", assignmentRoot("one", "1", hidden, shard))
		a.discover("/api/v1", coreDiscovery, configsPath)
		disconnected(t, a.get(hidden))
		a.get(hidden).reject(404)
		w.sendEvent("ADDED", assignmentRoot("two", "2", hidden, 7))
		a.get(hidden).reply(exchange{status: 403, response: object{"apiVersion": "v1", "kind": "Status", "status": "Failure", "code": 403, "message": privateLogValue}})
		w.sendEvent("ADDED", assignmentRoot("invalid", "3", hidden, -1))
		stop(a, w, addr, 3, 3, 1)
		check(a, object{"pool": "alpha=1"}, map[string]string{"one": "success", "two": "success", "invalid": "terminal"}, []string{"timeout", "success", "terminal"}, false)
	})
	t.Run("parallel-identifiers", func(t *testing.T) {
		a, w, addr := start(t, enable, "--workers=2")
		w.sendEvent("ADDED", assignmentRoot("first", "1", hidden, shard))
		a.discover("/api/v1", coreDiscovery, configsPath)
		held := a.get(hidden)
		w.sendEvent("ADDED", assignmentRoot("second", "2", hidden, shard-1))
		r := a.receive("GET", "other shard")
		if r.Method == "GET" && r.URL.Path == "/api/v1" {
			a.checkRequest(r, nil)
			io.WriteString(r.ResponseWriter, coreDiscovery)
			close(r.done)
			r = a.get(hidden)
		}
		if r.Method != "GET" || r.URL.Path != configsPath+"/"+hidden {
			t.Fatalf("unexpected %s %s", r.Method, r.URL)
		}
		a.checkRequest(r, nil)
		r.reject(404)
		held.reject(404)
		stop(a, w, addr, 2, 2, 0)
		check(a, object{}, map[string]string{"first": "success", "second": "success"}, []string{"success", "success"}, true)
	})
	t.Run("coalesced", func(t *testing.T) {
		a, w, addr := start(t, enable)
		w.sendEvent("ADDED", assignmentRoot("one", "1", hidden, shard))
		a.discover("/api/v1", coreDiscovery, configsPath)
		held := a.get(hidden)
		w.sendEvent("ADDED", assignmentRoot("two", "2", hidden, shard))
		w.sendEvent("ADDED", assignmentRoot("three", "3", hidden, shard))
		queueMetrics(t, addr, map[string]queueProgress{projection: {adds: 3, taken: 3, done: 3}, worker: {adds: 1, taken: 1}})
		held.reject(404)
		a.get(hidden).reject(404)
		stop(a, w, addr, 3, 2, 0)
		check(a, object{}, map[string]string{"one": "success", "two": "success", "three": "success"}, []string{"success", "success"}, false)
	})
	t.Run("fatal", func(t *testing.T) {
		a := startLogged(t, binary, projection, "dev --watch", enable)
		a.expect("GET", discovery, nil).reply(exchange{status: 403, response: object{"apiVersion": "v1", "kind": "Status", "status": "Failure", "code": 403, "message": privateLogValue}})
		a.finish(true)
		checkClientJSON(t, a.output, `{"event":"failure"}`)
	})
	for name, options := range map[string][]string{
		"duplicate": {enable, enable}, "missing-enable": {"--log-field=stage=dev"}, "assigned": {enable + "=true"},
		"invalid-field": {enable, "--log-field=5=oops"},
	} {
		t.Run("reject-"+name, func(t *testing.T) { startLogged(t, binary, projection, "dev --watch", options...).finish(true) })
	}
}
