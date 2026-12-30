package conformance

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

func snapshot(version string, items ...object) exchange {
	e := list(items...)
	e.response["metadata"] = object{"resourceVersion": version}
	return e
}

type watchStream struct {
	version string
	events  []object
	// Each entry counts HTTP requests triggered by one event. By default
	// wait for the GET only, without requiring the stream to close.
	waitFor []int
}

func watch(version string, events ...object) exchange {
	return exchange{method: "GET", path: base, status: 200, stream: &watchStream{version: version, events: events}}
}

func event(kind string, obj object) object {
	return object{"type": kind, "object": obj}
}

func (s *watchStream) checkQuery(t *testing.T, r *http.Request) {
	q := r.URL.Query()
	if q.Get("watch") != "true" || q.Get("allowWatchBookmarks") != "true" || q.Get("resourceVersion") != s.version {
		t.Errorf("expected watch from %q with bookmarks, got %v", s.version, q)
	}
}

func (s *watchStream) send(t *testing.T, w http.ResponseWriter, r *http.Request, next []chan struct{}) {
	for i, ev := range s.events {
		if err := json.NewEncoder(w).Encode(ev); err != nil {
			t.Error(err)
			return
		}
		w.(http.Flusher).Flush()
		// Keep the connection open until the expected GET arrives. A controller
		// that buffers the entire response cannot pass by processing events at EOF.
		if (ev["type"] == "ADDED" || ev["type"] == "MODIFIED") && len(next) > 0 {
			count := 1
			if i < len(s.waitFor) {
				count = s.waitFor[i]
			}
			if count == 0 {
				continue
			}
			select {
			case <-next[count-1]:
				next = next[count:]
			case <-r.Context().Done():
				t.Error("watch closed before reconciliation")
				return
			case <-time.After(4 * time.Second):
				t.Error("event was not reconciled while streaming")
				return
			}
		}
	}
}

func testWatch(t *testing.T, binary string) {
	initial := snapshot("10")
	stale := configMap("test", "11", "stale", "stale")
	fresh := read("test", configMap("test", "12", "want", nil))
	change := patch("test", "12", "want")
	denied := watch("10").reject(403)
	foreign := configMap("test", "11", "x", nil)
	foreign["metadata"].(object)["namespace"] = "other"
	expired := watch("10").reject(410)
	burst := watch("10",
		event("ADDED", configMap("test", "11", strings.Repeat("🩸", 16384), nil)),
		event("MODIFIED", configMap("test", "13", "stale", nil)),
	)
	burst.stream.waitFor = []int{2, 1} // GET and PATCH, then a converged GET.
	bookmark := event("BOOKMARK", object{
		"kind": "ConfigMap", "apiVersion": "v1", "metadata": object{"resourceVersion": "a+b/4="},
	})
	for _, tc := range []struct {
		name  string
		steps []exchange
	}{
		{"initial", []exchange{snapshot("10", configMap("test", "9", nil, nil)), fresh, change, denied}},
		{"added", []exchange{initial, watch("10", event("ADDED", stale)), fresh, change, watch("11").reject(403)}},
		{"large-and-converged", []exchange{
			initial, burst, fresh, change, read("test", configMap("test", "14", "want", "want")), watch("13").reject(403),
		}},
		{"object-gone-410", []exchange{initial, watch("10", event("ADDED", stale)), fresh.reject(410)}},
		{"modified-conflict", []exchange{initial, watch("10", event("MODIFIED", stale)), fresh, change.reject(409),
			read("test", configMap("test", "13", "new", nil)), patch("test", "13", "new"), watch("11").reject(403)}},
		{"deleted", []exchange{initial, watch("10", event("DELETED", stale)), watch("11").reject(403)}},
		{"opaque-bookmark", []exchange{
			initial, watch("10", event("DELETED", stale), bookmark), watch("a+b/4=").reject(403),
		}},
		{"expired-http", []exchange{initial, expired, snapshot("20", stale), fresh, change, watch("20").reject(403)}},
		{"expired-event", []exchange{initial, watch("10", event("ERROR", expired.response)), snapshot("20"), watch("20").reject(403)}},
		{"event-denied", []exchange{initial, watch("10", event("ERROR", denied.response))}},
		{"missing-list-version", []exchange{list()}},
		{"missing-event-version", []exchange{initial, watch("10", event("ADDED", configMap("test", "", "x", nil)))}},
		{"foreign-key", []exchange{initial, watch("10", event("MODIFIED", foreign))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A final 403 stops otherwise continuous runs. Early exit fails on any
			// unconsumed requests, and an unexpected reconnect fails the script.
			runArgs(t, binary, []string{"--watch"}, true, tc.steps...)
		})
	}
}
