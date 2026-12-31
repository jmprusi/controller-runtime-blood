package conformance

import (
	"bytes"
	"net/http"
	"net/url"
	"syscall"
	"testing"
	"time"
)

// Observe the client-go FIFO through keyed GETs. Finishing a WATCH and
// seeing its cursor on the next one fences the offers sent before EOF.
func TestConcurrentQueue(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope = personVersion + " Person dev "
		flag  = "--concurrent-queue=requests"
	)
	item := func(name, rv string) object {
		p := ownerRoot(name)
		p["metadata"].(object)["resourceVersion"] = rv
		return p
	}
	watch := func(a *reconcileAPI, rv string) request {
		a.t.Helper()
		return a.scopedWatches(map[string]watchScope{rv: {people, false}})[rv]
	}
	start := func(t *testing.T, options string) (*reconcileAPI, string, request) {
		t.Helper()
		a, addr := observedRequests(t, binary, flag+" "+options)
		a.expect("GET", people, nil).ok(personList("root"))
		return a, addr, watch(a, "root")
	}
	check := func(t *testing.T, addr string, want runtimeCounts) {
		t.Helper()
		if want.workers == 0 {
			want.workers = 1
		}
		managerMetrics(t, addr, 1, map[string]controllerSamples{"requests": {
			ready: 1, active: want.active, success: want.success + want.delayed + want.requeue, errors: want.failures, retries: want.failures - want.terminal,
		}})
		r := readRuntimeMetrics(addr)
		r.parse(t, map[string]runtimeCounts{"requests": want}, true)
		// The external queue has no instrumentation adapter. The ordinary
		// controller counters above must remain live without invented depth.
		for line := range bytes.Lines(r.body) {
			if bytes.HasPrefix(line, []byte("workqueue_")) {
				t.Fatalf("unexpected queue sample %s", line)
			}
		}
	}
	t.Run("initial-pages-then-fifo", func(t *testing.T) {
		a, addr := observedRequests(t, binary, flag+" --selector=team=ops")
		query := url.Values{"labelSelector": {"team=ops"}}
		first := personList("root", item("initial", "1"))
		first["metadata"].(object)["continue"] = "cursor+/="
		a.expect("GET", people, query).ok(first)
		query.Set("continue", "cursor+/=")
		a.expect("GET", people, query).ok(personList("root", item("queued", "2")))
		held, w := a.receive("GET", "watch or initial key"), a.receive("GET", "watch or initial key")
		if held.URL.Path == people {
			held, w = w, held
		}
		if held.Method != "GET" || held.URL.Path != people+"/initial" || w.Method != "GET" || w.URL.Path != people {
			t.Fatalf("unexpected initial calls %s and %s", held.URL, w.URL)
		}
		a.checkRequest(held, nil)
		query.Del("continue")
		query.Set("watch", "true")
		query.Set("allowWatchBookmarks", "true")
		query.Set("resourceVersion", "root")
		a.checkRequest(w, query)
		w.ResponseWriter.(http.Flusher).Flush()
		w.sendEvent("ADDED", item("new", "3"))
		w.sendEvent("MODIFIED", item("queued", "4"))
		w.sendEvent("MODIFIED", item("initial", "5"))
		w.sendEvent("MODIFIED", item("initial", "6"))
		close(w.done)
		query.Set("resourceVersion", "6")
		resumed := a.expect("GET", people, query)
		resumed.ResponseWriter.(http.Flusher).Flush()
		check(t, addr, runtimeCounts{active: 1})
		held.reject(404)
		for _, key := range []string{"queued", "new", "initial"} {
			a.get(key).reject(404)
		}
		check(t, addr, runtimeCounts{success: 4})
		stopManager(a, syscall.SIGTERM, resumed)
	})
	t.Run("cancel-before-last-page", func(t *testing.T) {
		a, _ := observedRequests(t, binary, flag)
		page := personList("root", item("waiting", "1"))
		page["metadata"].(object)["continue"] = "more"
		a.expect("GET", people, nil).ok(page)
		last := a.expect("GET", people, url.Values{"continue": {"more"}})
		stopManager(a, syscall.SIGTERM, last)
	})
	t.Run("parallel-dirty-shutdown", func(t *testing.T) {
		a, addr, w := start(t, "--workers=2")
		w.sendEvent("ADDED", item("left", "1"))
		left := a.get("left")
		w.sendEvent("MODIFIED", item("left", "2"))
		w.sendEvent("MODIFIED", item("left", "3"))
		w.sendEvent("ADDED", item("right", "4"))
		right := a.get("right")
		check(t, addr, runtimeCounts{workers: 2, active: 2})
		right.reject(404)
		w.sendEvent("ADDED", item("peer", "5"))
		a.get("peer").reject(404)
		left.reject(404)
		a.get("left").reject(404)
		check(t, addr, runtimeCounts{workers: 2, success: 4})
		w.sendEvent("ADDED", item("first", "6"))
		x := a.get("first")
		w.sendEvent("ADDED", item("second", "7"))
		y := a.get("second")
		w.sendEvent("ADDED", item("pending", "8"))
		close(w.done)
		resumed := watch(a, "8")
		check(t, addr, runtimeCounts{workers: 2, active: 2, success: 4})
		stopManager(a, syscall.SIGINT, resumed, x, y)
	})
	t.Run("namespace-is-part-of-key", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", personVersion+" Person * --watch --workers=2 "+flag, false)
		a.discover("/apis/lab.example/v1", groupDiscovery, allPeople)
		a.expect("GET", allPeople, nil).ok(personList("root"))
		w := a.scopedWatches(map[string]watchScope{"root": {allPeople, false}})["root"]
		w.sendEvent("ADDED", inNamespace("dev", item("same", "1")))
		x := scopedPeople(a, "dev").get("same")
		w.sendEvent("ADDED", inNamespace("prod", item("same", "2")))
		y := scopedPeople(a, "prod").get("same")
		stopManager(a, syscall.SIGTERM, w, x, y)
	})
	t.Run("queue-retry-not-retry-after-or-attempt-cap", func(t *testing.T) {
		t.Parallel()
		a, addr, w := start(t, "")
		w.sendEvent("ADDED", item("busy", "1"))
		r := a.get("busy")
		r.ResponseWriter.Header().Set("Retry-After", "30")
		begin := time.Now()
		r.reject(429)
		for range 5 {
			a.get("busy").reject(503)
		}
		last := a.get("busy")
		// Default client-go per-key waits 5+10+20+40+80+160 ms.
		checkDelay(t, begin, 270*time.Millisecond, 6*time.Second)
		last.reject(404)
		w.sendEvent("ADDED", item("terminal", "2"))
		a.get("terminal").reject(400)
		check(t, addr, runtimeCounts{failures: 7, terminal: 1, success: 1})
		w.sendEvent("ADDED", item("ready", "3"))
		a.get("ready").reject(404)
		check(t, addr, runtimeCounts{failures: 7, terminal: 1, success: 2})
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("blocked-attempt-times-out-and-retries", func(t *testing.T) {
		t.Parallel()
		a, addr, w := start(t, "--reconcile-timeout-ms=400")
		w.sendEvent("ADDED", item("slow", "1"))
		held := a.get("slow")
		disconnected(t, held)
		a.get("slow").reject(404)
		check(t, addr, runtimeCounts{timeouts: 1, failures: 1, success: 1})
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("forget-preserves-explicit-timer", func(t *testing.T) {
		t.Parallel()
		a, addr, w := start(t, "--verify-after-ms=500")
		row := item("timer", "1")
		w.sendEvent("ADDED", row)
		first := a.get("timer")
		w.sendEvent("MODIFIED", item("timer", "2"))
		close(w.done)
		resumed := watch(a, "2")
		begin := time.Now()
		first.ok(row)
		// The immediate dirty follow-up succeeds. Its Forget resets
		// limiter history but must leave the scheduled AddAfter intact.
		a.get("timer").reject(404)
		last := a.get("timer")
		checkDelay(t, begin, 460*time.Millisecond, 3*time.Second)
		last.reject(404)
		check(t, addr, runtimeCounts{delayed: 1, success: 2})
		stopManager(a, syscall.SIGTERM, resumed)
	})
	t.Run("metadata-poll", func(t *testing.T) {
		a, addr := observedRequests(t, binary, flag+" --metadata-only --requeue-until-label=team=ops")
		expectAccept(t, a.expect("GET", people, nil), acceptPartialList).ok(partialList("root"))
		w := expectAccept(t, watch(a, "root"), acceptPartial)
		w.sendEvent("ADDED", partialObject(item("ready", "1")))
		expectAccept(t, a.get("ready"), acceptPartial).ok(partialObject(item("ready", "2")))
		match := item("ready", "3")
		match["metadata"].(object)["labels"] = object{"team": "ops"}
		expectAccept(t, a.get("ready"), acceptPartial).ok(partialObject(match))
		check(t, addr, runtimeCounts{requeue: 1, success: 1})
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("dynamic-dirty-and-retire", func(t *testing.T) {
		a, addr, w := start(t, "--watch-dependency=v1,ConfigMap,site")
		p := item("kai", "1")
		w.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.discover("/api/v1", coreDiscovery, people)
		a.expect("GET", configsPath, nil).ok(snapshot("items").response)
		s := dynamicSynced(a, configsPath, "items", p)
		check(t, addr, runtimeCounts{success: 2})
		s.sendEvent("ADDED", indexedConfig("site", "2"))
		held := a.get("kai")
		s.sendEvent("MODIFIED", indexedConfig("site", "3"))
		s.sendEvent("MODIFIED", indexedConfig("site", "4"))
		close(s.done)
		next := a.ownedRequests(map[string]string{configsPath: "4"})[configsPath]
		held.ok(p)
		a.get("kai").ok(p)
		check(t, addr, runtimeCounts{success: 4})
		w.sendEvent("DELETED", item("kai", "5"))
		a.get("kai").reject(404)
		disconnected(t, next)
		check(t, addr, runtimeCounts{success: 5})
		stopManager(a, syscall.SIGTERM, w)
	})
	// Synthetic updates enter the same concurrent queue as real watch
	// offers. The original LIST and watch stay open across local resyncs.
	t.Run("resync-requests-delete", func(t *testing.T) {
		t.Parallel()
		a, _, w := start(t, "--sync-period-ms=100")
		p := item("current", "1")
		w.sendEvent("ADDED", p)
		a.get("current").ok(p)
		again := a.get("current")
		w.sendEvent("DELETED", item("current", "2"))
		close(w.done)
		next := watch(a, "2")
		again.ok(p)
		// The real delete delivers a request, later sweeps must omit it.
		a.get("current").reject(404)
		quietResync(t, a, 300*time.Millisecond)
		stopManager(a, syscall.SIGTERM, next)
	})
	t.Run("resync-busy-offers", func(t *testing.T) {
		t.Parallel()
		a, addr, w := start(t, "--workers=2 --sync-period-ms=250")
		busy, peer := item("busy", "1"), item("peer", "2")
		w.sendEvent("ADDED", busy)
		held := a.get("busy")
		w.sendEvent("ADDED", peer)
		a.get("peer").ok(peer)
		// Two completed sweeps must not admit another worker for busy.
		a.get("peer").ok(peer)
		last := a.get("peer")
		held.ok(busy)
		follow := a.get("busy")
		check(t, addr, runtimeCounts{workers: 2, active: 2, success: 3})
		stopManager(a, syscall.SIGTERM, w, last, follow)
	})
	t.Run("resync-predicate", func(t *testing.T) {
		t.Parallel()
		a, _, w := start(t, "--sync-period-ms=100 --event-filter=resource-version")
		p := item("current", "1")
		w.sendEvent("ADDED", p)
		a.get("current").ok(p)
		quietResync(t, a, 300*time.Millisecond)
		w.sendEvent("MODIFIED", item("current", "2"))
		stopManager(a, syscall.SIGTERM, w, a.get("current"))
	})
	t.Run("resync-retains-explicit-alarm", func(t *testing.T) {
		t.Parallel()
		a, _, w := start(t, "--sync-period-ms=250 --verify-after-ms=1000")
		p := item("timer", "1")
		w.sendEvent("ADDED", p)
		first := a.get("timer")
		begin := time.Now()
		first.ok(p)
		// A tick can run before the requested delay. Its successful
		// Forget must not cancel the driver's already scheduled alarm.
		again := a.get("timer")
		checkDelay(t, begin, 0, 850*time.Millisecond)
		w.sendEvent("DELETED", item("timer", "2"))
		close(w.done)
		next := watch(a, "2")
		again.reject(404)
		a.get("timer").reject(404)
		alarm := a.get("timer")
		checkDelay(t, begin, 950*time.Millisecond, 3*time.Second)
		alarm.reject(404)
		quietResync(t, a, 350*time.Millisecond)
		stopManager(a, syscall.SIGTERM, next)
	})
	t.Run("cancel-long-delay", func(t *testing.T) {
		a, addr, w := start(t, "--verify-after-ms=60000")
		row := item("sleeping", "1")
		w.sendEvent("ADDED", row)
		a.get("sleeping").ok(row)
		check(t, addr, runtimeCounts{delayed: 1})
		stopManager(a, syscall.SIGTERM, w)
	})
	for name, extra := range map[string]string{
		"one-shot": flag, "empty": "--watch --concurrent-queue=", "unknown": "--watch --concurrent-queue=other",
		"duplicate": "--watch " + flag + " " + flag, "bare": "--watch --concurrent-queue",
		"attempts": "--watch " + flag + " --max-attempts=3", "retry-base": "--watch " + flag + " --retry-base-ms=5",
		"retry-max": "--watch " + flag + " --retry-max-ms=30000", "retry-fast": "--watch " + flag + " --retry-fast-attempts=1",
		"retry-bucket": "--watch " + flag + " --retry-qps=10 --retry-burst=100", "resync-zero": "--watch " + flag + " --sync-period-ms=0",
		"resync-overflow":  "--watch " + flag + " --sync-period-ms=86400001",
		"resync-duplicate": "--watch " + flag + " --sync-period-ms=100 --sync-period-ms=100",
		"priority":         "--watch " + flag + " --priority-annotation=example.org/order", "dispatch": "--watch " + flag + " --reconcile-qps=10",
		"queue-driver": "--watch " + flag + " --queue-driver=requests,bounded-fifo,16",
	} {
		t.Run("reject-"+name, func(t *testing.T) { startRuntime(t, binary, "requests", scope+extra, false).finish(true) })
	}
	// The manager now accepts the same queue on an explicitly named
	// request registration. Its callback still performs a keyed live GET.
	t.Run("manager-request-registration", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", "--controller=requests,lab.example/v1,Person,dev,requests"+sharedFlags+" "+flag, false)
		a.discover("/apis/lab.example/v1", groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("root"))
		w := watch(a, "root")
		w.sendEvent("ADDED", item("one", "1"))
		a.get("one").reject(404)
		w.sendEvent("DELETED", item("one", "2"))
		a.get("one").reject(404)
		stopManager(a, syscall.SIGTERM, w)
	})
}

// Check a bounded interval spanning multiple local resync ticks. An
// unexpected API call or early process exit fails the assertion immediately.
func quietResync(t *testing.T, a *reconcileAPI, d time.Duration) {
	t.Helper()
	select {
	case r := <-a.requests:
		t.Fatalf("unexpected %s %s during local resync", r.Method, r.URL)
	case <-a.exited:
		t.Fatalf("exited during resync: %s", a.output)
	case <-time.After(d):
	}
}
