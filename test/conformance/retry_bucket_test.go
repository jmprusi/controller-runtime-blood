package conformance

import (
	"syscall"
	"testing"
	"time"
)

func TestRetryBucket(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope     = personVersion + " Person dev"
		discovery = "/apis/lab.example/v1"
		single    = " --retry-qps=1 --retry-burst=1"
		base      = " --retry-base-ms=100"
	)
	requests := func(t *testing.T, flags string, items ...object) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "requests", scope+flags, false)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("roots", items...))
		return a
	}
	t.Run("shared-across-workers", func(t *testing.T) {
		t.Parallel()
		a := requests(t, base+" --retry-qps=1 --retry-burst=2 --workers=4", ownerRoot("a"), ownerRoot("b"), ownerRoot("c"), ownerRoot("d"))
		reads := func(want map[string]bool) request {
			t.Helper()
			r := a.receive("GET", "worker read")
			if r.Method != "GET" || !want[r.URL.Path] {
				t.Fatalf("unexpected %s %s", r.Method, r.URL)
			}
			a.checkRequest(r, nil)
			delete(want, r.URL.Path)
			return r
		}
		paths := func() map[string]bool {
			return map[string]bool{people + "/a": true, people + "/b": true, people + "/c": true, people + "/d": true}
		}
		first := paths()
		var held []request
		for len(first) > 0 {
			held = append(held, reads(first))
		}
		// Release all failures together. Completion order may vary, but
		// there are only two tokens in the registration's initial burst.
		begin := time.Now()
		for _, r := range held {
			r.reject(503)
		}
		second := paths()
		for _, window := range [][2]int{{70, 700}, {70, 700}, {930, 1700}, {1900, 2800}} {
			retry := reads(second)
			checkDelay(t, begin, time.Duration(window[0])*time.Millisecond, time.Duration(window[1])*time.Millisecond)
			retry.reject(404)
		}
		a.finish(false)
	})
	t.Run("fresh-and-verify-bypass-debt", func(t *testing.T) {
		t.Parallel()
		a := requests(t, single+base+" --watch --verify-after-ms=120")
		r := a.scopedWatches(map[string]watchScope{"roots": {people, false}})["roots"]
		r.sendEvent("ADDED", ownerRoot("a"))
		first := a.get("a")
		begin := time.Now()
		first.reject(503)
		r.sendEvent("ADDED", ownerRoot("b"))
		a.get("b").reject(503)
		a.get("a").reject(404)
		// B has reserved a future token. New work and RequeueAfter can
		// still run on the sole worker while that reservation is pending.
		r.sendEvent("ADDED", ownerRoot("fresh"))
		held := a.get("fresh")
		start := time.Now()
		held.ok(ownerRoot("fresh"))
		verify := a.get("fresh")
		checkDelay(t, start, 95*time.Millisecond, 600*time.Millisecond)
		checkDelay(t, begin, 0, 800*time.Millisecond)
		verify.reject(404)
		last := a.get("b")
		checkDelay(t, begin, 930*time.Millisecond, 1800*time.Millisecond)
		last.reject(404)
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("retired-attempts-do-not-reserve", func(t *testing.T) {
		t.Parallel()
		a := requests(t, base+" --retry-burst=2 --retry-qps=1 --watch --max-attempts=2")
		r := a.scopedWatches(map[string]watchScope{"roots": {people, false}})["roots"]
		r.sendEvent("ADDED", ownerRoot("bad"))
		a.get("bad").reject(400)
		r.sendEvent("ADDED", ownerRoot("a"))
		first := a.get("a")
		begin := time.Now()
		first.reject(503)
		a.get("a").reject(503) // exhausted, no reservation for a third attempt
		r.sendEvent("ADDED", ownerRoot("b"))
		a.get("b").reject(503)
		last := a.get("b")
		checkDelay(t, begin, 160*time.Millisecond, 750*time.Millisecond)
		last.reject(404)
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("per-registration", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", devController+" "+prodController+single+base, false)
		a.discover(discovery, groupDiscovery, people)
		b := scopedPeople(a, "prod")
		b.discover(discovery, groupDiscovery, prodPeople)
		left, right := managerLists(a, b)
		left.ok(personList("dev", ownerRoot("kai")))
		right.ok(personList("prod", inNamespace("prod", ownerRoot("kai"))))
		both := func() []request {
			t.Helper()
			x, y := a.receive("GET", "first registration"), a.receive("GET", "other registration")
			if x.URL.Path == prodPeople+"/kai" {
				x, y = y, x
			}
			if x.Method != "GET" || y.Method != "GET" || x.URL.Path != people+"/kai" || y.URL.Path != prodPeople+"/kai" {
				t.Fatalf("unexpected %s and %s", x.URL, y.URL)
			}
			a.checkRequest(x, nil)
			a.checkRequest(y, nil)
			return []request{x, y}
		}
		held := both()
		begin := time.Now()
		for _, r := range held {
			r.reject(409)
		}
		retries := both()
		checkDelay(t, begin, 75*time.Millisecond, 750*time.Millisecond)
		for _, r := range retries {
			r.reject(404)
		}
		a.finish(false)
	})
	t.Run("retry-after-max", func(t *testing.T) {
		t.Parallel()
		a := startReconcile(t, binary, personArgs+single+" --cache --retry-base-ms=350 --retry-max-ms=350", false)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("root", personObject("a", "1", object{"message": "a"}, nil), personObject("b", "2", object{"message": "b"}, nil)))
		first := a.patch("a", "1", object{key: "a"})
		begin := time.Now()
		first.reject(409)
		second := a.patch("b", "2", object{key: "b"})
		second.ResponseWriter.Header().Set("Retry-After", "2")
		second.reject(429)
		retry := a.get("a")
		checkDelay(t, begin, 310*time.Millisecond, 900*time.Millisecond)
		retry.reject(404)
		// The longer server floor wins over both the 350ms backoff and
		// the one-second token reservation, without adding the delays.
		retry = a.get("b")
		checkDelay(t, begin, 1900*time.Millisecond, 2700*time.Millisecond)
		retry.reject(404)
		a.finish(false)
	})
	t.Run("dispatch-still-limits-retry", func(t *testing.T) {
		t.Parallel()
		a := startReconcile(t, binary, personArgs+single+base+" --reconcile-qps=1 --reconcile-burst=1", false)
		a.discover(discovery, groupDiscovery, people)
		page := a.page("")
		begin := time.Now()
		page.ok(personList("root", ownerRoot("a")))
		a.get("a").reject(503)
		retry := a.get("a")
		checkDelay(t, begin, 920*time.Millisecond, 1800*time.Millisecond)
		retry.reject(404)
		a.finish(false)
	})
	t.Run("upper-bound", func(t *testing.T) {
		a := requests(t, " --retry-burst=100000 --retry-qps=100000", ownerRoot("kai"))
		a.get("kai").reject(404)
		a.finish(false)
	})
	t.Run("legacy", func(t *testing.T) {
		p := configMap("kai", "1", "same", "same")
		runArgs(t, binary, []string{"--retry-qps=2", "--retry-burst=1", "--retry-base-ms=10"}, false,
			list(p), read("kai", p).reject(503), read("kai", p))
	})
	for mode, flags := range map[string]string{
		"qps-only": " --retry-qps=1", "burst-only": " --retry-burst=1", "zero-qps": " --retry-qps=0 --retry-burst=1",
		"zero-burst": " --retry-qps=1 --retry-burst=0", "overflow-qps": " --retry-qps=100001 --retry-burst=1",
		"overflow-burst": " --retry-qps=1 --retry-burst=100001", "signed-qps": " --retry-qps=+1 --retry-burst=1",
		"negative-burst": " --retry-qps=1 --retry-burst=-1", "fraction": " --retry-qps=1.2 --retry-burst=1",
		"empty": " --retry-qps=1 --retry-burst=", "duplicate-qps": single + " --retry-qps=1", "duplicate-burst": single + " --retry-burst=1",
	} {
		t.Run("invalid-"+mode, func(t *testing.T) { startRuntime(t, binary, "manager", devController+flags, false).finish(true) })
	}
	t.Run("invalid-requests", func(t *testing.T) { startRuntime(t, binary, "requests", scope+" --retry-qps=2", false).finish(true) })
}
