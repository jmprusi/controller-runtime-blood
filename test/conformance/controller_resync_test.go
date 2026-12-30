package conformance

import (
	"net/http"
	"syscall"
	"testing"
	"time"
)

func TestControllerResync(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope     = personVersion + " Person dev"
		discovery = "/apis/lab.example/v1"
		period    = " --sync-period-ms=200"
	)
	quiet := func(a *reconcileAPI, d time.Duration) {
		a.t.Helper()
		select {
		case r := <-a.requests:
			a.t.Fatalf("unexpected %s %s during quiet period", r.Method, r.URL)
		case <-a.exited:
			a.t.Fatalf("early exit: %s", a.output)
		case <-time.After(d):
		}
	}
	begin := func(t *testing.T, command, args string) (*reconcileAPI, request, time.Time) {
		t.Helper()
		a := startRuntime(t, binary, command, args, false)
		a.discover(discovery, groupDiscovery, people)
		if command == "requests" {
			page := a.expect("GET", people, nil)
			now := time.Now()
			page.ok(personList("root"))
			return a, a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"], now
		}
		page := a.page("")
		now := time.Now()
		page.ok(personList("root"))
		return a, a.watch("root"), now
	}
	drift := func(name, rv string) object {
		p := ownerRoot(name)
		p["metadata"].(object)["resourceVersion"] = rv
		p["spec"].(object)["message"] = "repair"
		return p
	}
	for name, tc := range map[string][2]string{
		"reconcile": {"reconcile", personArgs + informerFlags},
		"manager":   {"manager", devController + informerFlags},
		"shared":    {"manager", devController + sharedFlags},
	} {
		t.Run(name+"-cached-drift", func(t *testing.T) {
			t.Parallel()
			a, r, synced := begin(t, tc[0], tc[1]+period)
			p := drift("kai", "1")
			r.sendEvent("ADDED", p)
			a.patch("kai", "1", object{key: "repair"}).ok(p)
			// Until a newer watch event arrives, the original revision
			// remains the sole source of truth in the local snapshot.
			again := a.patch("kai", "1", object{key: "repair"})
			checkDelay(t, synced, 175*time.Millisecond, time.Second)
			again.ok(p)
			off := drift("kai", "2")
			delete(off["metadata"].(object), "labels")
			r.sendEvent("MODIFIED", off)
			quiet(a, 350*time.Millisecond)
			if tc[0] == "reconcile" {
				r.sendEvent("ERROR", exchange{}.reject(403).response)
				close(r.done)
				a.failed("403")
				return
			}
			stopManager(a, syscall.SIGTERM, r)
		})
	}
	t.Run("requests-delete", func(t *testing.T) {
		t.Parallel()
		a, r, synced := begin(t, "requests", scope+" --watch"+period)
		p := ownerRoot("kai")
		r.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		again := a.get("kai")
		checkDelay(t, synced, 175*time.Millisecond, time.Second)
		again.ok(p)
		r.sendEvent("DELETED", indexedPerson("kai", "2", ""))
		a.get("kai").reject(404)
		quiet(a, 450*time.Millisecond)
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("predicates", func(t *testing.T) {
		t.Parallel()
		const filters = " --event-filter=generation --event-filter=labels --event-filter=annotations --event-filter=resource-version"
		a, r, _ := begin(t, "requests", scope+" --watch --sync-period-ms=80"+filters)
		p := ownerRoot("kai")
		r.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		// All four predicates compare the snapshot with itself.
		quiet(a, 240*time.Millisecond)
		r.sendEvent("MODIFIED", indexedPerson("kai", "2", ""))
		a.get("kai").reject(404)
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("backoff-wins", func(t *testing.T) {
		t.Parallel()
		a, r, _ := begin(t, "manager", devController+sharedFlags+" --sync-period-ms=60 --retry-base-ms=400")
		r.sendEvent("ADDED", drift("kai", "1"))
		first := a.patch("kai", "1", object{key: "repair"})
		failed := time.Now()
		first.reject(503)
		retry := a.get("kai")
		checkDelay(t, failed, 365*time.Millisecond, time.Second)
		stopManager(a, syscall.SIGTERM, r, retry)
	})
	t.Run("verification-wins", func(t *testing.T) {
		t.Parallel()
		a, r, _ := begin(t, "manager", devController+sharedFlags+" --sync-period-ms=100 --verify-after-ms=400")
		p := drift("kai", "1")
		r.sendEvent("ADDED", p)
		first := a.patch("kai", "1", object{key: "repair"})
		start := time.Now()
		first.ok(p)
		verify := a.get("kai")
		checkDelay(t, start, 365*time.Millisecond, time.Second)
		stopManager(a, syscall.SIGTERM, r, verify)
	})
	t.Run("busy-priority-coalescing", func(t *testing.T) {
		t.Parallel()
		a, r, _ := begin(t, "manager", devController+sharedFlags+" --workers=1 --sync-period-ms=250 --priority-annotation=urgency")
		slow, fast := drift("a", "1"), drift("z", "2")
		fast["metadata"].(object)["annotations"].(object)["urgency"] = "10"
		r.sendEvent("ADDED", slow)
		a.patch("a", "1", object{key: "repair"}).ok(slow)
		r.sendEvent("ADDED", fast)
		a.patch("z", "2", object{key: "repair"}).ok(fast)
		busy := drift("busy", "3")
		busy["metadata"].(object)["annotations"].(object)["urgency"] = "-1"
		r.sendEvent("ADDED", busy)
		held := a.patch("busy", "3", object{key: "repair"})
		// Two ticks while a worker is occupied yield one pending visit per
		// root, ordered by priority when capacity becomes available.
		quiet(a, 550*time.Millisecond)
		held.ok(busy)
		a.patch("z", "2", object{key: "repair"}).ok(fast)
		last := a.patch("a", "1", object{key: "repair"})
		stopManager(a, syscall.SIGTERM, r, last)
	})
	t.Run("operator-secondary-expiry", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "operator", "dev --watch"+period, false)
		a.discover(discovery, greetingDiscovery, greetings)
		a.discover("/api/v1", coreDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("roots"))
		a.expect("GET", configsPath, nil).ok(snapshot("items").response)
		w := a.scopedWatches(map[string]watchScope{"roots": {greetings, false}, "items": {configsPath, false}})
		p := greeting("kai", "1", "hello", greetingFinalizer)
		p["status"] = greetingStatus(3, "Reconciled")
		child := configsPath + "/kai"
		w["roots"].sendEvent("ADDED", p)
		a.expect("GET", child, nil).ok(greetingConfig(p, "2", "hello"))
		w["items"].sendEvent("ERROR", exchange{}.reject(410).response)
		close(w["items"].done)
		pending := a.expect("GET", configsPath, nil)
		quiet(a, 450*time.Millisecond)
		pending.ok(snapshot("fresh").response)
		// A resumed watch and the first post-sync tick may race.
		read, next := a.receive("GET", "child"), a.receive("GET", "resumed watch")
		if read.URL.Path == configsPath {
			read, next = next, read
		}
		if read.Method != "GET" || read.URL.Path != child || next.Method != "GET" || next.URL.Path != configsPath {
			t.Fatalf("unexpected %s and %s", read.URL, next.URL)
		}
		a.checkRequest(read, nil)
		a.checkRequest(next, map[string][]string{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {"fresh"}})
		next.ResponseWriter.(http.Flusher).Flush()
		read.ok(greetingConfig(p, "3", "drift"))
		held := operatorMutation(a, "PATCH", child, object{"metadata": object{"resourceVersion": "3"}, "data": object{"message": "hello"}})
		stopManager(a, syscall.SIGTERM, w["roots"], next, held)
	})
	t.Run("cancel", func(t *testing.T) {
		a, r, _ := begin(t, "requests", scope+" --watch --sync-period-ms=86400000")
		begin := time.Now()
		stopManager(a, syscall.SIGTERM, r)
		checkDelay(t, begin, 0, time.Second)
	})
	for name, n := range map[string]string{
		"empty": "", "zero": "0", "negative": "-1", "sign": "+1", "fraction": "0.5", "overflow": "86400001", "duplicate": "2 --sync-period-ms=2",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", devController+sharedFlags+" --sync-period-ms="+n, false).finish(true)
		})
	}
	for name, tc := range map[string][2]string{
		"manager-uncached": {"manager", devController + " --watch"}, "manager-once": {"manager", devController + " --cache"},
		"live": {"reconcile", personArgs + " --watch"}, "reconcile-once": {"reconcile", personArgs + " --cache"},
		"requests-once": {"requests", scope}, "operator-once": {"operator", "dev"},
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, tc[0], tc[1]+period, false).finish(true) })
	}
	t.Run("invalid-legacy", func(t *testing.T) { startQueue(t, binary, "--watch", "--cache", "--sync-period-ms=100").finish(true) })
}
