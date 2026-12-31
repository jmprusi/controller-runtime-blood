package conformance

import (
	"net/url"
	"syscall"
	"testing"
	"time"
)

// All offers are present before the first GET finishes. The live gate
// outranks every other key and holds the worker through the retry delay.
// Neither the new priority nor a second event may duplicate the callback.
func TestRequeuePriority(t *testing.T) {
	binary := clientBinary(t)
	const (
		flag       = "--requeue-priority="
		concurrent = "--concurrent-priority-queue=requests"
		annotation = "ops.example/rank"
	)
	row := func(name, rv, rank string) object {
		r := personObject(name, rv, nil, object{annotation: rank})
		r["metadata"].(object)["uid"] = "id-" + name
		return r
	}
	start := func(t *testing.T, opts, initial string, dirty bool) (*reconcileAPI, string, request, request, object) {
		t.Helper()
		a, addr := observedRequests(t, binary, opts)
		alpha := row("alpha", "1", initial)
		a.expect("GET", people, nil).ok(personList("root", alpha, row("old", "2", "-20")))
		held, w := a.receive("GET", "initial read or watch"), a.receive("GET", "initial read or watch")
		if held.URL.Path == people {
			held, w = w, held
		}
		if held.Method != "GET" || held.URL.Path != people+"/alpha" || w.Method != "GET" || w.URL.Path != people {
			t.Fatalf("unexpected initial requests %s %s and %s %s", held.Method, held.URL, w.Method, w.URL)
		}
		a.checkRequest(held, nil)
		a.checkRequest(w, url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {"root"}})
		w.sendEvent("ADDED", row("gate", "3", "2147483647"))
		w.sendEvent("ADDED", row("peer", "4", "1"))
		rv := "4"
		if dirty {
			rv = "5"
			w.sendEvent("MODIFIED", row("alpha", rv, "30"))
		}
		close(w.done)
		resumed := a.scopedWatches(map[string]watchScope{rv: {people, false}})[rv]
		return a, addr, resumed, held, alpha
	}
	for _, mode := range []string{"default", "concurrent"} {
		opts := "--retry-base-ms=40 --retry-max-ms=40"
		if mode == "concurrent" {
			opts = concurrent + " --priority-annotation=" + annotation
		}
		for _, tc := range []struct {
			name, value, initial string
			dirty                bool
			order                []string
		}{
			{"promote", "2147483647", "-10", false, []string{"alpha", "peer", "old"}},
			// An accidental nil inherits 10 in concurrent mode and -100
			// in the default dispatcher. Both give a different order than 0.
			{"zero", "0", "10", false, []string{"peer", "alpha", "old"}},
			{"demote", "-2147483648", "10", false, []string{"peer", "old", "alpha"}},
			{"dirty-beats-lower", "-50", "-10", true, []string{"alpha", "peer", "old"}},
		} {
			for _, result := range []string{"after", "poll", "error"} {
				t.Run(mode+"-"+result+"-"+tc.name, func(t *testing.T) {
					t.Parallel()
					args := opts + " " + flag + tc.value
					switch result {
					case "after":
						args += " --verify-after-ms=40"
					case "poll":
						args += " --requeue-until-label=team=ops"
					}
					a, addr, w, held, alpha := start(t, args, tc.initial, tc.dirty)
					counts := runtimeCounts{workers: 1, success: 4}
					switch result {
					case "after":
						held.ok(alpha)
						counts.delayed = 1
					case "poll":
						held.ok(alpha)
						counts.requeue = 1
					case "error":
						held.reject(503)
						counts.failures = 1
					}
					gate := a.get("gate")
					// Any attempt before gate exits would violate the worker bound.
					// Wait past the configured 40ms (5ms in the ranked limiter).
					select {
					case r := <-a.requests:
						t.Fatalf("unexpected concurrent %s %s", r.Method, r.URL)
					case <-a.exited:
						t.Fatal("worker stopped with queued keys")
					case <-time.After(100 * time.Millisecond):
					}
					gate.reject(404)
					order := tc.order
					if tc.dirty && mode == "default" {
						// The unannotated dirty event has rank zero, like peer, and was
						// enqueued after it. Both outrank the untouched initial key.
						order = []string{"peer", "alpha", "old"}
					}
					for _, name := range order {
						a.get(name).reject(404)
					}
					managerMetrics(t, addr, 1, map[string]controllerSamples{"requests": {ready: 1, success: 5 - counts.failures, errors: counts.failures, retries: counts.failures}})
					readRuntimeMetrics(addr).parse(t, map[string]runtimeCounts{"requests": counts}, true)
					if mode == "default" && !tc.dirty {
						sample := queueMetrics(t, addr, map[string]queueProgress{"requests": {adds: 5, taken: 5, done: 5, retries: 1}})["requests"]
						if _, ok := sample.depth[tc.value]; !ok {
							t.Fatalf("missing requeue priority %s among %v", tc.value, sample.depth)
						}
					}
					stopManager(a, syscall.SIGTERM, w)
				})
			}
		}
		t.Run(mode+"-terminal", func(t *testing.T) {
			a, addr, w, held, _ := start(t, opts+" "+flag+"42", "10", false)
			held.reject(400)
			for _, name := range []string{"gate", "peer", "old"} {
				a.get(name).reject(404)
			}
			checkRequestMetrics(t, addr, runtimeCounts{success: 3, failures: 1, terminal: 1}, 0)
			stopManager(a, syscall.SIGTERM, w)
		})
	}
	for name, invalid := range map[string]string{
		"one-shot": flag + "1", "empty": "--watch " + flag, "bare": "--watch --requeue-priority",
		"plus": "--watch " + flag + "+1", "non-integer": "--watch " + flag + "0.5", "overflow": "--watch " + flag + "2147483648",
		"underflow": "--watch " + flag + "-2147483649", "double-sign": "--watch " + flag + "--1", "duplicate": "--watch " + flag + "0 " + flag + "0",
		"fifo": "--watch --concurrent-queue=requests " + flag + "1", "fifo-last": "--watch " + flag + "-1 --concurrent-queue=requests",
	} {
		t.Run("reject-"+name, func(t *testing.T) {
			startRuntime(t, binary, "requests", personVersion+" Person dev "+invalid, false).finish(true)
		})
	}
	t.Run("reject-manager", func(t *testing.T) {
		startRuntime(t, binary, "manager", devController+sharedFlags+" "+flag+"10", false).finish(true)
	})
}
