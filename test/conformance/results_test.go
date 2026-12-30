package conformance

import (
	"fmt"
	"net/http"
	"testing"
	"time"
)

func checkDelay(t *testing.T, start time.Time, min, max time.Duration) {
	t.Helper()
	if d := time.Since(start); d < min || d > max {
		t.Fatalf("request arrived after %s, expected %s to %s", d, min, max)
	}
}

func TestReconcileResults(t *testing.T) {
	binary := clientBinary(t)
	const discovery = "/apis/lab.example/v1"
	start := func(t *testing.T, mode, flags string) *reconcileAPI {
		args := personArgs
		if mode == "manager" {
			args = devController
		}
		a := startRuntime(t, binary, mode, args+" "+flags, false)
		a.discover(discovery, groupDiscovery, people)
		return a
	}
	initial := personObject("kai", "1", object{"message": "first"}, nil)
	changed := personObject("kai", "3", object{"message": "next"}, object{key: "first"})
	done := personObject("kai", "4", object{"message": "next"}, object{key: "next"})
	peer := personObject("peer", "2", object{"message": "ok"}, object{key: "ok"})

	t.Run("verify-until-converged", func(t *testing.T) {
		a := start(t, "reconcile", "--cache --verify-after-ms=120")
		a.page("").ok(personList("2", initial))
		first := a.patch("kai", "1", object{key: "first"})
		begin := time.Now()
		first.ok(initial)
		fresh := a.get("kai")
		checkDelay(t, begin, 100*time.Millisecond, time.Second)
		fresh.ok(changed)
		second := a.patch("kai", "3", object{key: "next"})
		begin = time.Now()
		second.ok(done)
		fresh = a.get("kai")
		checkDelay(t, begin, 100*time.Millisecond, time.Second)
		fresh.ok(done)
		a.finish(false)
	})
	t.Run("legacy-verify", func(t *testing.T) {
		q := startQueue(t, binary, "--cache", "--verify-after-ms=100", "--max-attempts=1")
		cm := configMap("a", "1", "x", nil)
		q.respond(list(cm))
		q.respond(patch("a", "1", "x"))
		q.respond(read("a", cm).reject(404))
		q.finish(false)
	})
	t.Run("verify-replaced-uid", func(t *testing.T) {
		a := start(t, "reconcile", "--cache --verify-after-ms=50")
		original := personObject("kai", "1", object{"message": "old"}, nil)
		original["metadata"].(object)["uid"] = "uid-a"
		a.page("").ok(personList("2", original))
		a.patch("kai", "1", object{key: "old"}).ok(original)
		replacement := personObject("kai", "3", object{"message": "replacement"}, nil)
		replacement["metadata"].(object)["uid"] = "uid-b"
		a.get("kai").ok(replacement)
		a.finish(false)
	})
	t.Run("only-successful-patches", func(t *testing.T) {
		a := start(t, "manager", "--verify-after-ms=50 --isolate-errors")
		a.page("").ok(personList("5", peer, initial, personObject("gone", "3", object{}, nil), personObject("denied", "4", object{}, nil)))
		a.get("peer").ok(peer)
		a.get("kai").ok(initial)
		a.patch("kai", "1", object{key: "first"}).reject(404)
		a.get("gone").reject(404)
		a.get("denied").reject(403)
		a.finish(false)
	})
	t.Run("watch-before-verification", func(t *testing.T) {
		t.Parallel()
		a := start(t, "reconcile", "--watch --cache --verify-after-ms=400")
		a.page("").ok(personList("2", initial))
		write := a.patch("kai", "1", object{key: "first"})
		begin := time.Now()
		write.ok(initial)
		first := a.watch("2")
		first.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"resourceVersion": "3"}})
		close(first.done)
		stream := a.watch("3")
		stream.ResponseWriter.(http.Flusher).Flush()
		// A clean reconnect must preserve the initial verification deadline.
		fresh := a.get("kai")
		checkDelay(t, begin, 375*time.Millisecond, 1500*time.Millisecond)
		fresh.ok(done)
		close(stream.done)
		a.watch("3").reject(403)
		a.finish(true)
	})
	t.Run("preempt-and-replace-timer", func(t *testing.T) {
		t.Parallel()
		a := start(t, "manager", "--watch --cache --verify-after-ms=900")
		a.page("").ok(personList("2", initial))
		write := a.patch("kai", "1", object{key: "first"})
		begin := time.Now()
		write.ok(initial)
		stream := a.watch("2")
		stream.ResponseWriter.(http.Flusher).Flush()
		// Space the two deadlines apart enough to catch a stale first timer.
		select {
		case r := <-a.requests:
			t.Fatalf("unexpected request before event: %s", r.URL)
		case <-time.After(200 * time.Millisecond):
		}
		stream.sendEvent("MODIFIED", changed)
		write = a.patch("kai", "3", object{key: "next"})
		checkDelay(t, begin, 0, 750*time.Millisecond)
		begin = time.Now()
		write.ok(done)
		fresh := a.get("kai")
		checkDelay(t, begin, 860*time.Millisecond, 2*time.Second)
		fresh.ok(done)
		close(stream.done)
		a.watch("3").reject(403)
		a.failed("dev-sync", "403")
	})
	t.Run("verify-only-eligible-keys", func(t *testing.T) {
		t.Parallel()
		a := start(t, "manager", "--watch --cache --verify-after-ms=400")
		a.page("").ok(personList("2", initial))
		a.patch("kai", "1", object{key: "first"}).ok(initial)
		stream := a.watch("2")
		stream.sendEvent("DELETED", personObject("kai", "3", object{}, nil))
		stream.sendEvent("ADDED", personObject("peer", "4", object{"message": "ok"}, nil))
		current := personObject("peer", "5", object{"message": "ok"}, object{key: "ok"})
		a.patch("peer", "4", object{key: "ok"}).ok(current)
		// A converged cache notification does not replace the scheduled live
		// check. By then the older timer for the deleted key is also due.
		stream.sendEvent("MODIFIED", current)
		a.get("peer").ok(current)
		close(stream.done)
		a.watch("5").reject(403)
		a.failed("dev-sync", "403")
	})
	t.Run("reset-budget-after-repair", func(t *testing.T) {
		a := start(t, "manager", "--cache --retry-base-ms=30 --max-attempts=2 --verify-after-ms=60")
		a.page("").ok(personList("2", initial))
		a.patch("kai", "1", object{key: "first"}).reject(409)
		a.get("kai").ok(changed)
		a.patch("kai", "3", object{key: "next"}).ok(done)
		// Successful requeue starts a fresh two-attempt budget.
		a.get("kai").reject(503)
		a.get("kai").ok(done)
		a.finish(false)
	})
	t.Run("capped-backoff", func(t *testing.T) {
		t.Parallel()
		a := start(t, "reconcile", "--max-attempts=5 --retry-max-ms=260 --retry-base-ms=160")
		a.page("").ok(personList("2", initial))
		read := a.get("kai")
		for _, delay := range []time.Duration{160, 260, 260, 260} {
			begin := time.Now()
			read.reject(503)
			read = a.get("kai")
			checkDelay(t, begin, (delay-20)*time.Millisecond, (delay+220)*time.Millisecond)
		}
		read.ok(done)
		a.finish(false)
	})
	t.Run("retry-after-exceeds-cap", func(t *testing.T) {
		t.Parallel()
		a := start(t, "manager", "--workers=1 --retry-base-ms=10 --retry-max-ms=20 --max-attempts=2")
		a.page("").ok(personList("3", initial, peer))
		read := a.get("kai")
		read.ResponseWriter.Header().Set("Retry-After", "1")
		begin := time.Now()
		read.reject(429)
		other := a.get("peer")
		checkDelay(t, begin, 0, 800*time.Millisecond)
		other.ok(peer)
		retry := a.get("kai")
		checkDelay(t, begin, 975*time.Millisecond, 2*time.Second)
		retry.ok(done)
		a.finish(false)
	})
	for _, n := range []int{1, 2} {
		t.Run(fmt.Sprintf("fail-after-%d", n), func(t *testing.T) {
			a := start(t, "reconcile", fmt.Sprintf("--max-attempts=%d --retry-base-ms=10", n))
			a.page("").ok(personList("2", initial))
			for range n {
				a.get("kai").reject(503)
			}
			a.finish(true)
		})
	}
	t.Run("legacy-isolate", func(t *testing.T) {
		q := startQueue(t, binary, "--isolate-errors", "--retry-base-ms=15", "--retry-max-ms=15", "--max-attempts=2")
		bad, good := configMap("bad", "1", "x", nil), configMap("good", "2", "y", nil)
		q.respond(list(bad, good))
		q.respond(read("bad", bad).reject(503))
		q.respond(read("good", good))
		q.respond(patch("good", "2", "y"))
		q.respond(read("bad", bad).reject(503))
		q.finish(false)
	})
	for _, status := range []int{403, 503} {
		t.Run(fmt.Sprintf("isolate-%d", status), func(t *testing.T) {
			a := start(t, "manager", "--watch --isolate-errors --workers=1 --max-attempts=2 --retry-base-ms=30")
			a.page("").ok(personList("1"))
			stream := a.watch("1")
			stream.sendEvent("ADDED", initial)
			a.get("kai").reject(status)
			if status == 503 {
				a.get("kai").reject(status)
			}
			// A different key reaching the sole worker proves the failure
			// was consumed before a new notification reactivates the first.
			stream.sendEvent("ADDED", peer)
			a.get("peer").ok(peer)
			stream.sendEvent("MODIFIED", changed)
			a.get("kai").reject(503)
			a.get("kai").ok(changed)
			a.patch("kai", "3", object{key: "next"}).ok(done)
			close(stream.done)
			a.watch("3").reject(403)
			a.failed("dev-sync", "403")
		})
	}
	t.Run("isolate-cached-policy", func(t *testing.T) {
		a := start(t, "reconcile", "--watch --cache --isolate-errors")
		bad := personObject("kai", "1", object{"message": 42}, nil)
		other := personObject("peer", "2", object{"message": "ok"}, nil)
		a.page("").ok(personList("2", bad, other))
		a.patch("peer", "2", object{key: "ok"}).ok(peer)
		stream := a.watch("2")
		stream.sendEvent("MODIFIED", changed)
		a.patch("kai", "3", object{key: "next"}).ok(done)
		close(stream.done)
		a.watch("3").reject(403)
		a.finish(true)
	})
	for _, stage := range []string{"discovery", "list", "watch"} {
		t.Run("fatal-"+stage, func(t *testing.T) {
			a := startRuntime(t, binary, "manager", devController+" --watch --isolate-errors", false)
			if stage == "discovery" {
				a.expect("GET", discovery, nil).reject(403)
			} else {
				a.discover(discovery, groupDiscovery, people)
				if stage == "list" {
					a.page("").reject(403)
				} else {
					a.page("").ok(personList("2"))
					a.watch("2").reject(403)
				}
			}
			a.failed("dev-sync", "403")
		})
	}
	t.Run("valid-bounds", func(t *testing.T) {
		a := start(t, "reconcile", "--verify-after-ms=3600000 --retry-base-ms=1 --retry-max-ms=3600000 --max-attempts=32")
		a.page("").ok(personList("1"))
		a.finish(false)
	})
	for name, flags := range map[string]string{
		"verify-zero": "--verify-after-ms=0", "verify-overflow": "--verify-after-ms=3600001",
		"nondecimal": "--retry-base-ms=1.5", "negative": "--retry-base-ms=-1",
		"base-zero": "--retry-base-ms=0", "base-overflow": "--retry-base-ms=3600001 --retry-max-ms=3600000",
		"max-zero": "--retry-max-ms=0", "max-overflow": "--retry-max-ms=3600001",
		"cap-below-base": "--retry-base-ms=150 --retry-max-ms=100",
		"attempts-zero":  "--max-attempts=0", "attempts-overflow": "--max-attempts=33",
		"duplicate-delay": "--verify-after-ms=1 --verify-after-ms=2", "duplicate-base": "--retry-base-ms=1 --retry-base-ms=2",
		"duplicate-max": "--retry-max-ms=100 --retry-max-ms=200", "duplicate-attempts": "--max-attempts=2 --max-attempts=3",
		"duplicate-isolation": "--isolate-errors --isolate-errors", "isolation-value": "--isolate-errors=true",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", devController+" "+flags, false).finish(true)
		})
	}
}
