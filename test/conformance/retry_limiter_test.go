package conformance

import (
	"syscall"
	"testing"
	"time"
)

func TestRetryLimiter(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope     = personVersion + " Person dev"
		discovery = "/apis/lab.example/v1"
		one       = " --retry-fast-attempts=1 --retry-base-ms=100 --retry-max-ms=500"
	)
	requests := func(t *testing.T, flags string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "requests", scope+flags, false)
		a.discover(discovery, groupDiscovery, people)
		return a
	}
	t.Run("two-fast-then-constant-slow", func(t *testing.T) {
		t.Parallel()
		a := requests(t, " --retry-fast-attempts=2 --retry-base-ms=160 --retry-max-ms=500 --max-attempts=5")
		a.expect("GET", people, nil).ok(personList("root", ownerRoot("kai")))
		call := a.get("kai")
		for _, slow := range []bool{false, false, true, true} {
			start := time.Now()
			call.reject(503)
			call = a.get("kai")
			if slow {
				checkDelay(t, start, 465*time.Millisecond, time.Second)
			} else {
				checkDelay(t, start, 135*time.Millisecond, 300*time.Millisecond)
			}
		}
		call.reject(503)
		a.finish(false)
	})
	t.Run("per-key-and-reset", func(t *testing.T) {
		t.Parallel()
		a := requests(t, " --watch"+one)
		a.expect("GET", people, nil).ok(personList("root"))
		r := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
		r.sendEvent("ADDED", ownerRoot("a"))
		a.get("a").reject(503)
		next := a.get("a")
		slow := time.Now()
		next.reject(503)
		// During A's slow delay, B gets its own full fast budget.
		r.sendEvent("ADDED", ownerRoot("b"))
		b := a.get("b")
		fast := time.Now()
		b.reject(503)
		b = a.get("b")
		checkDelay(t, fast, 80*time.Millisecond, 350*time.Millisecond)
		b.reject(404)
		success := a.get("a")
		checkDelay(t, slow, 460*time.Millisecond, time.Second)
		success.ok(ownerRoot("a"))
		// The next key starting on the sole worker confirms A completed.
		r.sendEvent("DELETED", ownerRoot("marker"))
		a.get("marker").reject(404)
		r.sendEvent("MODIFIED", indexedPerson("a", "2", "site"))
		reset := a.get("a")
		fast = time.Now()
		reset.reject(409)
		retry := a.get("a")
		checkDelay(t, fast, 80*time.Millisecond, 350*time.Millisecond)
		retry.reject(404)
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("cached-manager-retry-after", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", devController+" --cache"+one, false)
		a.discover(discovery, groupDiscovery, people)
		p := personObject("kai", "1", object{"message": "old"}, nil)
		a.page("").ok(personList("root", p))
		write := a.patch("kai", "1", object{key: "old"})
		write.ResponseWriter.Header().Set("Retry-After", "1")
		start := time.Now()
		write.reject(429)
		read := a.get("kai")
		checkDelay(t, start, 950*time.Millisecond, 2*time.Second)
		read.ok(personObject("kai", "2", object{"message": "new"}, nil))
		conflict := a.patch("kai", "2", object{key: "new"})
		start = time.Now()
		conflict.reject(409)
		last := a.get("kai")
		checkDelay(t, start, 460*time.Millisecond, time.Second)
		last.reject(404)
		a.finish(false)
	})
	t.Run("ceiling-keeps-budget", func(t *testing.T) {
		a := startReconcile(t, binary, personArgs+" --retry-fast-attempts=100000 --max-attempts=2 --retry-base-ms=10", false)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("1", ownerRoot("kai")))
		a.get("kai").reject(503)
		a.get("kai").reject(503)
		a.failed("503")
	})
	for mode, value := range map[string]string{
		"empty": "", "signed": "+1", "negative": "-1", "zero": "0", "fraction": "0.5", "overflow": "100001", "duplicate": "2 --retry-fast-attempts=3",
	} {
		t.Run("invalid-"+mode, func(t *testing.T) {
			startRuntime(t, binary, "requests", scope+" --retry-fast-attempts="+value, false).finish(true)
		})
	}
	t.Run("invalid-manager", func(t *testing.T) {
		startRuntime(t, binary, "manager", devController+" --retry-fast-attempts", false).finish(true)
	})
}
