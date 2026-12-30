package conformance

import (
	"encoding/json"
	"net/http"
	"strconv"
	"testing"
)

// Send a complete batch without waiting for individual reads. Most cached
// events require no API calls, and a clean EOF must still drain queued writes.
func batch(version string, events ...object) exchange {
	e := watch(version, events...)
	e.stream.waitFor = make([]int, len(events))
	return e
}

func (r request) sendEvent(kind string, cm object) {
	json.NewEncoder(r.ResponseWriter).Encode(event(kind, cm))
	r.ResponseWriter.(http.Flusher).Flush()
}

func testCache(t *testing.T, binary string) {
	once := []string{"--cache"}
	// Both runs see the same 100 objects and must issue the same ten PATCHes.
	// The default single worker makes the expected HTTP order deterministic.
	var items []object
	var direct, cached []exchange
	for i := 1; i <= 100; i++ {
		version := strconv.Itoa(i)
		name := "cm-" + version
		got := name
		if i%10 == 0 {
			got = "stale"
		}
		cm := configMap(name, version, name, got)
		items = append(items, cm)
		direct = append(direct, read(name, cm))
		if got != name {
			change := patch(name, version, name)
			direct = append(direct, change)
			cached = append(cached, change)
		}
	}
	t.Run("traffic-direct", func(t *testing.T) {
		runArgs(t, binary, nil, false, append([]exchange{list(items...)}, direct...)...)
	})
	t.Run("traffic-cached", func(t *testing.T) {
		runArgs(t, binary, once, false, append([]exchange{list(items...)}, cached...)...)
	})

	live := []string{"--watch", "--cache", "--workers=1"}
	a := configMap("a", "1", "want", nil)
	initial := snapshot("2", a)
	first := patch("a", "1", "want")
	denied := func(rv string) exchange { return watch(rv).reject(403) }
	foreign := configMap("b", "2", nil, nil)
	foreign["metadata"].(object)["namespace"] = "other"
	irrelevant := configMap("a", "3", "want", nil)
	irrelevant["data"].(object)["other"] = "unrelated"
	irrelevant["metadata"].(object)["annotations"] = object{"unrelated": "keep"}
	renewed := configMap("a", "3", "want", nil)
	renewed["metadata"].(object)["uid"] = "replacement"
	disabled := configMap("a", "4", "want", nil)
	disabled["metadata"].(object)["labels"] = object{label: "false"}
	deleting := configMap("a", "4", "want", nil)
	deleting["metadata"].(object)["deletionTimestamp"] = "2026-01-01T00:00:00Z"
	for _, tc := range []struct {
		name  string
		flags []string
		fail  bool
		steps []exchange
	}{
		{"duplicate-flag", []string{"--cache", "--cache"}, true, nil},
		{"snapshot", once, false, []exchange{snapshot("4", a, configMap("b", "2", "done", "done"), configMap("c", "3", nil, "old")), first, patch("c", "3", nil)}},
		{"invalid-list-key", once, true, []exchange{snapshot("3", a, foreign)}},
		{"missing-item-version", once, true, []exchange{snapshot("3", a, configMap("b", "", nil, nil))}},
		{"live-retries", once, false, []exchange{
			initial, first.reject(409), read("a", configMap("a", "3", "new", nil)), patch("a", "3", "new").reject(503),
			read("a", configMap("a", "4", "latest", nil)), patch("a", "4", "latest"),
		}},
		{"foreign-event", live, true, []exchange{snapshot("1"), batch("1", event("MODIFIED", foreign))}},
		{"missing-event-version", live, true, []exchange{snapshot("1"), batch("1", event("ADDED", configMap("a", "", nil, nil)))}},
		{"irrelevant-across-eof", live, true, []exchange{
			initial, first, batch("2", event("MODIFIED", irrelevant)),
			batch("3", event("MODIFIED", configMap("a", "4", "want", nil))), denied("4"),
		}},
		{"duplicate-version", live, true, []exchange{
			initial, first, batch("2", event("MODIFIED", configMap("a", "1", "changed", nil))), denied("1"),
		}},
		{"uid-changed", live, true, []exchange{
			initial, first, batch("2", event("MODIFIED", renewed)), patch("a", "3", "want"), denied("3"),
		}},
		{"annotation-presence", live, true, []exchange{
			initial, first, batch("2", event("MODIFIED", configMap("a", "3", "want", ""))),
			patch("a", "3", "want"), denied("3"),
		}},
		{"source-presence", live, true, []exchange{
			snapshot("2", configMap("a", "1", nil, nil)), batch("2", event("MODIFIED", configMap("a", "3", "", nil))),
			patch("a", "3", ""), denied("3"),
		}},
		{"opt-in", live, true, []exchange{
			initial, first, batch("2", event("MODIFIED", disabled), event("MODIFIED", configMap("a", "5", "want", nil))),
			patch("a", "5", "want"), denied("5"),
		}},
		{"delete-and-recreate", live, true, []exchange{
			initial, first, batch("2", event("DELETED", configMap("a", "3", nil, nil)), event("ADDED", configMap("a", "4", "want", nil))),
			patch("a", "4", "want"), denied("4"),
		}},
		{"replace-on-relist", live, true, []exchange{
			initial, first, watch("2").reject(410), snapshot("4", configMap("b", "3", "second", nil)), patch("b", "3", "second"),
			batch("4", event("ADDED", configMap("a", "5", "want", nil))), patch("a", "5", "want"), denied("5"),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) { runArgs(t, binary, tc.flags, tc.fail, tc.steps...) })
	}

	// A blocked PATCH holds A in flight. A second worker processing B proves
	// all preceding events have reached the store before we release A.
	for _, tc := range []struct {
		name, kind         string
		update             object
		conflict, followUp bool
	}{
		{"latest-snapshot", "MODIFIED", configMap("a", "4", "new", nil), false, true},
		{"evicted", "DELETED", configMap("a", "4", "new", nil), false, false},
		{"disabled", "MODIFIED", disabled, false, false},
		{"terminating", "MODIFIED", deleting, false, false},
		{"evicted-before-retry", "DELETED", configMap("a", "4", "new", nil), true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := startQueue(t, binary, "--workers=2", "--cache", "--watch")
			q.respond(snapshot("1"))
			stream := q.next(watch("1"))
			stream.sendEvent("ADDED", configMap("a", "2", "before", nil))
			write := patch("a", "2", "before")
			held := q.next(write)
			stream.sendEvent("MODIFIED", configMap("a", "3", "new", nil))
			stream.sendEvent(tc.kind, tc.update)
			stream.sendEvent("ADDED", configMap("b", "5", "marker", nil))
			q.respond(patch("b", "5", "marker"))
			close(stream.done)
			if tc.conflict {
				write = write.reject(409)
			}
			held.reply(write)
			if tc.followUp {
				q.respond(patch("a", "4", "new"))
			}
			q.respond(denied("5"))
			q.finish(true)
		})
	}
}
