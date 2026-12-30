package conformance

import (
	"io"
	"syscall"
	"testing"
	"time"
)

// The manager's request queue projects ShardAssignments into a second,
// independently measured queue. A target retry must never rerun projection.
func TestAssignmentsMetrics(t *testing.T) {
	binary := clientBinary(t)
	const (
		projection = "assignments"
		target     = "assignments/typed"
		deadline   = "--reconcile-timeout-ms="
	)
	prepare := func(t *testing.T, flags string) (*reconcileAPI, string) {
		t.Helper()
		l := loopback(t)
		addr := l.Addr().String()
		l.Close()
		a := startRuntime(t, binary, projection, "dev --watch "+metricsFlag+addr+" "+flags, false)
		a.discover("/apis/lab.example/v1", assignmentDiscovery, configsPath)
		return a, addr
	}
	start := func(t *testing.T, flags string) (*reconcileAPI, request, string) {
		t.Helper()
		a, addr := prepare(t, flags)
		a.expect("GET", assignmentPath, nil).ok(assignmentList("start"))
		w := a.scopedWatches(map[string]watchScope{"start": {assignmentPath, false}})["start"]
		return a, w, addr
	}
	check := func(t *testing.T, addr string, projected int, counts runtimeCounts, progress queueProgress) runtimeDuration {
		t.Helper()
		managerMetrics(t, addr, 1, map[string]controllerSamples{projection: {ready: 1, success: float64(projected)}})
		queueMetrics(t, addr, map[string]queueProgress{
			projection: {adds: projected, taken: projected, done: projected}, target: progress,
		})
		counts.typed = true
		return readRuntimeMetrics(addr).parse(t, map[string]runtimeCounts{
			projection: {workers: counts.workers, success: float64(projected)}, target: counts,
		}, true)[target]
	}
	t.Run("minimum-timeout", func(t *testing.T) {
		a, w, addr := start(t, deadline+"1")
		// 1ms is now a valid worker timeout and must not end the WATCH.
		check(t, addr, 0, runtimeCounts{workers: 1}, queueProgress{})
		close(w.done)
		resumed := a.scopedWatches(map[string]watchScope{"start": {assignmentPath, false}})
		stopManager(a, syscall.SIGTERM, resumed["start"])
	})
	t.Run("snapshot-vs-live", func(t *testing.T) {
		a, addr := prepare(t, "")
		a.expect("GET", assignmentPath, nil).ok(assignmentList("initial",
			assignmentRoot("first", "1", "snapshot", 1),
			assignmentRoot("second", "2", "snapshot", 2)))
		w, held := assignmentBootstrap(a, "initial", "snapshot", true)
		// Once the first attempt is in flight, the other initial shard
		// waits in the typed queue with the informer's low priority.
		waiting := func(n int) *queueSample {
			t.Helper()
			return queueMetrics(t, addr, map[string]queueProgress{
				projection: {adds: n, taken: n, done: n}, target: {adds: n, taken: 1},
			})[target]
		}
		if s := waiting(2); s.depth["-100"] != 1 {
			t.Fatalf("initial priority did not reach typed work: %v", s.depth)
		}
		w.sendEvent("ADDED", assignmentRoot("third", "3", "live", 3))
		if s := waiting(3); s.depth["-100"] != 1 || s.depth["0"] != 1 {
			t.Fatalf("expected low snapshot and normal live priorities: %v", s.depth)
		}
		held.reject(404)
		a.get("live").reject(404)
		a.get("snapshot").reject(404)
		check(t, addr, 3, runtimeCounts{workers: 1, success: 3}, queueProgress{adds: 3, taken: 3, done: 3})
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("coalescing-and-projection-error", func(t *testing.T) {
		a, w, addr := start(t, "")
		w.sendEvent("ADDED", assignmentRoot("first", "1", "same", 7))
		a.discover("/api/v1", coreDiscovery, configsPath)
		held := a.get("same")
		// Three successful projections produce just two typed attempts,
		// since all three use the same target and shard.
		w.sendEvent("ADDED", assignmentRoot("second", "2", "same", 7))
		w.sendEvent("ADDED", assignmentRoot("third", "3", "same", 7))
		check(t, addr, 3, runtimeCounts{workers: 1, active: 1}, queueProgress{adds: 1, taken: 1})
		held.reject(404)
		a.get("same").reject(404)
		// Invalid source data fails at projection, before typed admission.
		w.sendEvent("ADDED", assignmentRoot("invalid", "4", "same", "bad"))
		managerMetrics(t, addr, 1, map[string]controllerSamples{projection: {ready: 1, success: 3, errors: 1}})
		queueMetrics(t, addr, map[string]queueProgress{
			projection: {adds: 4, taken: 4, done: 4}, target: {adds: 2, taken: 2, done: 2},
		})
		readRuntimeMetrics(addr).parse(t, map[string]runtimeCounts{
			projection: {workers: 1, success: 3, failures: 1, terminal: 1},
			target:     {workers: 1, success: 2, typed: true},
		}, true)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("retry-and-queue-wait", func(t *testing.T) {
		t.Parallel()
		a, w, addr := start(t, deadline+"450 --retry-base-ms=300 --max-attempts=2")
		begin := time.Now()
		w.sendEvent("ADDED", assignmentRoot("first", "1", "slow", 1))
		a.discover("/api/v1", coreDiscovery, configsPath)
		held := a.get("slow")
		w.sendEvent("ADDED", assignmentRoot("second", "2", "queued", 2))
		check(t, addr, 2, runtimeCounts{workers: 1, active: 1}, queueProgress{adds: 2, taken: 1})
		disconnected(t, held)
		checkDelay(t, begin, 405*time.Millisecond, time.Second)
		queued := a.get("queued")
		counts := runtimeCounts{workers: 1, active: 1, failures: 1, timeouts: 1}
		first := check(t, addr, 2, counts, queueProgress{adds: 2, taken: 2, done: 1, retries: 1})
		if first.seconds < 0.405 {
			t.Fatalf("timeout recorded only %gs of work", first.seconds)
		}
		// Although this request waited for a whole timeout, its own
		// attempt can still succeed while the first key backs off.
		time.Sleep(85 * time.Millisecond)
		queued.reject(404)
		retry := a.get("slow")
		checkDelay(t, begin, 705*time.Millisecond, 1800*time.Millisecond)
		counts.success = 1
		check(t, addr, 2, counts, queueProgress{adds: 3, taken: 3, done: 2, retries: 1}).follows(t, first)
		retry.reject(404)
		w.sendEvent("ADDED", assignmentRoot("third", "3", "denied", 3))
		a.get("denied").reject(403)
		check(t, addr, 3, runtimeCounts{workers: 1, success: 2, failures: 2, terminal: 1, timeouts: 1},
			queueProgress{adds: 4, taken: 4, done: 4, retries: 1})
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("get-and-patch-share-deadline", func(t *testing.T) {
		t.Parallel()
		a, w, addr := start(t, deadline+"650 --retry-base-ms=100 --max-attempts=2")
		begin := time.Now()
		w.sendEvent("ADDED", assignmentRoot("first", "1", "app", 7))
		a.discover("/api/v1", coreDiscovery, configsPath)
		get := a.get("app")
		time.Sleep(375 * time.Millisecond)
		get.ok(indexedConfig("app", "old"))
		patch := func(rv string) request {
			t.Helper()
			return operatorMutation(a, "PATCH", configsPath+"/app", object{
				"metadata": object{"resourceVersion": rv}, "data": object{"shard-7": "ready"},
			})
		}
		disconnected(t, patch("old"))
		checkDelay(t, begin, 600*time.Millisecond, 925*time.Millisecond)
		a.get("app").ok(indexedConfig("app", "fresh"))
		updated := indexedConfig("app", "done")
		updated["data"] = object{"shard-7": "ready"}
		patch("fresh").ok(updated)
		check(t, addr, 1, runtimeCounts{workers: 1, success: 1, failures: 1, timeouts: 1},
			queueProgress{adds: 2, taken: 2, done: 2, retries: 1})
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("budget-and-nontimeout", func(t *testing.T) {
		t.Parallel()
		a, w, addr := start(t, deadline+"230 --max-attempts=2 --retry-base-ms=40")
		w.sendEvent("ADDED", assignmentRoot("first", "1", "slow", 1))
		a.discover("/api/v1", coreDiscovery, configsPath)
		for range 2 {
			disconnected(t, a.get("slow"))
		}
		w.sendEvent("ADDED", assignmentRoot("second", "2", "peer", 2))
		a.get("peer").reject(504)
		a.get("peer").reject(404)
		// A gateway error is retryable but not a local worker deadline.
		check(t, addr, 2, runtimeCounts{workers: 1, success: 1, failures: 3, timeouts: 2},
			queueProgress{adds: 4, taken: 4, done: 4, retries: 2})
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("active-and-shutdown", func(t *testing.T) {
		a, w, addr := start(t, deadline+"3600000 --workers=2")
		w.sendEvent("ADDED", assignmentRoot("first", "1", "same", 1))
		a.discover("/api/v1", coreDiscovery, configsPath)
		first := a.get("same")
		w.sendEvent("ADDED", assignmentRoot("second", "2", "same", 2))
		// Worker-local API sessions may each discover the target once.
		second := a.receive("GET", "second target")
		if second.URL.Path == "/api/v1" && second.Method == "GET" {
			a.checkRequest(second, nil)
			io.WriteString(second.ResponseWriter, coreDiscovery)
			close(second.done)
			second = a.get("same")
		}
		if second.URL.Path != configsPath+"/same" || second.Method != "GET" {
			t.Fatalf("unexpected %s %s", second.Method, second.URL)
		}
		a.checkRequest(second, nil)
		check(t, addr, 2, runtimeCounts{workers: 2, active: 2}, queueProgress{adds: 2, taken: 2})
		stopManager(a, syscall.SIGTERM, first, second, w)
		if readRuntimeMetrics(addr).err == nil {
			t.Fatal("metrics still serving after shutdown")
		}
	})
	for mode, value := range map[string]string{
		"empty": "", "signed": "+1", "negative": "-1", "fraction": "0.5",
		"overflow": "3600001", "duplicate": "1 " + deadline + "1",
	} {
		t.Run("invalid-"+mode, func(t *testing.T) {
			startRuntime(t, binary, projection, "dev --watch "+deadline+value, false).finish(true)
		})
	}
}
