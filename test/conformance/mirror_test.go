// Package conformance runs a controller binary against a loopback Kubernetes API.
package conformance

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	base  = "/api/v1/namespaces/sample/configmaps"
	key   = "mirror.blood.dev/message"
	label = "mirror.blood.dev/enabled"
)

type object = map[string]any

// nil distinguishes an absent key from a present empty string.
func configMap(name, version string, source, annotation any) object {
	meta := object{
		"name": name, "namespace": "sample", "resourceVersion": version,
		"labels": object{label: "true"},
	}
	if annotation != nil {
		meta["annotations"] = object{key: annotation, "other": "keep"}
	}
	cm := object{"apiVersion": "v1", "kind": "ConfigMap", "metadata": meta}
	if source != nil {
		cm["data"] = object{"message": source}
	}
	return cm
}

type exchange struct {
	method, path string
	patch        object
	status       int
	response     object
	stream       *watchStream
}

func list(items ...object) exchange {
	if items == nil {
		items = []object{}
	}
	return exchange{method: "GET", path: base, status: 200, response: object{
		"apiVersion": "v1", "kind": "ConfigMapList", "items": items,
	}}
}

func read(name string, cm object) exchange {
	return exchange{method: "GET", path: base + "/" + name, status: 200, response: cm}
}

func patch(name, version string, value any) exchange {
	return exchange{method: "PATCH", path: base + "/" + name, patch: object{"metadata": object{
		"resourceVersion": version, "annotations": object{key: value},
	}}, status: 200, response: configMap(name, "updated", value, value)}
}

func (e exchange) reject(code int) exchange {
	e.status = code
	e.response = object{
		"apiVersion": "v1", "kind": "Status", "status": "Failure", "code": code,
		"reason": map[int]string{403: "Forbidden", 404: "NotFound", 409: "Conflict", 410: "Expired", 429: "TooManyRequests", 503: "ServiceUnavailable"}[code],
	}
	return e
}

func readPatch(t *testing.T, r *http.Request) object {
	t.Helper()
	if got := r.Header.Get("Content-Type"); got != "application/merge-patch+json" {
		t.Errorf("wrong merge patch content type %q", got)
	}
	var got object
	if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
		t.Error(err)
	}
	return got
}

func checkPatch(t *testing.T, r *http.Request, want object) {
	t.Helper()
	if got := readPatch(t, r); !reflect.DeepEqual(got, want) {
		t.Errorf("patch %v, want %v", got, want)
	}
}

// Each invocation must exhaust exactly the expected sequence of HTTP requests.
// Compare decoded merge patches so key order and JSON escaping do not matter.
func run(t *testing.T, binary string, wantFailure bool, steps ...exchange) {
	t.Helper()
	runArgs(t, binary, nil, wantFailure, steps...)
}

func runArgs(t *testing.T, binary string, args []string, wantFailure bool, steps ...exchange) {
	t.Helper()
	var mu sync.Mutex
	started := make([]chan struct{}, len(steps))
	for i := range started {
		started[i] = make(chan struct{})
	}
	index := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if index >= len(steps) {
			mu.Unlock()
			t.Errorf("unexpected %s %s", r.Method, r.URL)
			w.WriteHeader(400)
			return
		}
		i := index
		index++
		mu.Unlock()
		want := steps[i]
		close(started[i])
		if r.Method != want.method || r.URL.Path != want.path {
			t.Errorf("request %d: got %s %s, want %s %s", i+1, r.Method, r.URL, want.method, want.path)
			w.WriteHeader(400)
			return
		}
		if want.path == base && r.URL.Query().Get("labelSelector") != label+"=true" {
			t.Errorf("missing or incorrect selector in %s", r.URL)
		}
		if want.stream != nil {
			want.stream.checkQuery(t, r)
		} else if r.URL.Query().Has("watch") {
			t.Errorf("unexpected watch: %v", r.URL)
		}
		if want.patch != nil {
			checkPatch(t, r, want.patch)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(want.status)
		if want.stream != nil && want.status == 200 {
			want.stream.send(t, w, r, started[i+1:])
			return
		}
		if err := json.NewEncoder(w).Encode(want.response); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, append([]string{strings.TrimPrefix(server.URL, "http://127.0.0.1:"), "sample"}, args...)...)
	cmd.WaitDelay = time.Second
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil || cmd.ProcessState == nil || !cmd.ProcessState.Exited() || (err != nil) != wantFailure {
		t.Errorf("controller returned %v (expected failure %t), output %s", err, wantFailure, out)
	}
	mu.Lock()
	defer mu.Unlock()
	if index != len(steps) {
		t.Errorf("saw %d of %d requests, next expected %s %s", index, len(steps), steps[index].method, steps[index].path)
	}
}

func TestMirror(t *testing.T) {
	binary := os.Getenv("CONTROLLER")
	if binary == "" {
		// Plain go test ./... always tests a fresh reference, even on a clean checkout.
		binary = filepath.Join(t.TempDir(), "reference")
		cmd := exec.CommandContext(t.Context(), "go", "build", "-o", binary, "../reference")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build reference: %v\n%s", err, out)
		}
	}
	// The initial list is stale. No decision or write may use its values or version.
	initial := list(configMap("test", "1", "stale", "stale"))
	for _, tc := range []struct {
		name               string
		source, annotation any
		write              bool
	}{
		{"new", "é\n\"hello\" 🩸", nil, true},
		{"update", "new", "old", true},
		{"empty", "", nil, true},
		{"current", "yes", "yes", false},
		{"absent", nil, nil, false},
		{"clear", nil, "old", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps := []exchange{initial, read("test", configMap("test", "2", tc.source, tc.annotation))}
			if tc.write {
				change := patch("test", "2", tc.source)
				run(t, binary, false, append(steps, change)...)
				// Replay the persisted result. A converged object must not be written again.
				steps = []exchange{list(change.response), read("test", change.response)}
			}
			run(t, binary, false, steps...)
		})
	}
	current := read("test", configMap("test", "2", "want", "old"))
	change := patch("test", "2", "want")
	disabled := configMap("test", "2", "want", "old")
	delete(disabled["metadata"].(object), "labels")
	deleting := configMap("test", "2", "want", "old")
	deleting["metadata"].(object)["deletionTimestamp"] = "2026-01-01T00:00:00Z"
	second := configMap("second.cm", "8", "done", "done")
	foreign := configMap("test", "2", "want", "old")
	foreign["metadata"].(object)["namespace"] = "other"
	sole := configMap("test", "2", nil, "old")
	sole["metadata"].(object)["annotations"] = object{key: "old"}
	clear := patch("test", "2", nil)
	clear.patch["metadata"].(object)["annotations"] = nil
	for _, tc := range []struct {
		name  string
		fail  bool
		steps []exchange
	}{
		{"empty-list", false, []exchange{list()}},
		{"foreign-list-key", true, []exchange{list(foreign)}},
		{"foreign-read-key", true, []exchange{initial, read("test", foreign)}},
		{"different-read-name", true, []exchange{initial, read("test", second)}},
		{"clear-sole-annotation", false, []exchange{initial, read("test", sole), clear}},
		{"label-removed", false, []exchange{initial, read("test", disabled)}},
		{"deleting", false, []exchange{initial, read("test", deleting)}},
		{"gone-before-read", false, []exchange{initial, current.reject(404)}},
		{"gone-before-write", false, []exchange{initial, current, change.reject(404)}},
		{"list-denied", true, []exchange{initial.reject(403)}},
		{"read-denied", true, []exchange{initial, current.reject(403)}},
		{"write-denied", true, []exchange{initial, current, change.reject(403)}},
		{"multiple-keys", false, []exchange{
			list(current.response, second), current, change, read("second.cm", second),
		}},
		{"conflict-recovery", false, []exchange{
			initial, current, change.reject(409),
			read("test", configMap("test", "3", "newer", "old")), patch("test", "3", "newer"),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) { run(t, binary, tc.fail, tc.steps...) })
	}
	t.Run("watch", func(t *testing.T) { testWatch(t, binary) })
	t.Run("queue", func(t *testing.T) { testQueue(t, binary) })
	t.Run("cache", func(t *testing.T) { testCache(t, binary) })
	t.Run("controllers", func(t *testing.T) { testControllers(t, binary) })
	t.Run("parity", func(t *testing.T) { testParity(t, binary) })
	t.Run("conflict-limit", func(t *testing.T) {
		steps := []exchange{initial}
		for i := 2; i <= 4; i++ {
			version := fmt.Sprint(i)
			steps = append(steps, read("test", configMap("test", version, "want", "old")), patch("test", version, "want").reject(409))
		}
		run(t, binary, true, steps...)
	})
}
