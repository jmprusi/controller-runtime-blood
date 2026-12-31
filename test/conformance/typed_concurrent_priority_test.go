package conformance

import (
	"io"
	"strconv"
	"syscall"
	"testing"
	"time"
)

// Queue keys here are projected (namespace, target, shard) values. Hold a
// target GET and wait for projection completions before releasing it. A watch
// cursor alone would not prove the typed queue had received all the offers.
func TestTypedConcurrentPriority(t *testing.T) {
	binary := clientBinary(t)
	const (
		projection = "assignments"
		typed      = "assignments/typed"
		prefix     = "--concurrent-priority-queue="
		queue      = prefix + typed
		watch      = "--watch " + queue
		rank       = "ops.example/rank"
		annotation = " --priority-annotation=" + rank
	)
	row := func(rv int, target string, shard int64, priority string) object {
		id := strconv.Itoa(rv)
		r := assignmentRoot("source-"+id, id, target, shard)
		if priority != "" {
			r["metadata"].(object)["annotations"] = object{rank: priority}
		}
		return r
	}
	start := func(t *testing.T, opts string, initial ...object) (*reconcileAPI, request, request, string) {
		t.Helper()
		l := loopback(t)
		addr := l.Addr().String()
		l.Close()
		a := startRuntime(t, binary, projection, "dev "+watch+" "+metricsFlag+addr+opts, false)
		a.discover("/apis/lab.example/v1", assignmentDiscovery, configsPath)
		a.expect("GET", assignmentPath, nil).ok(assignmentList("start", initial...))
		w, held := assignmentBootstrap(a, "start", "hold", true)
		return a, w, held, addr
	}
	projected := func(t *testing.T, addr string, count int) {
		t.Helper()
		managerMetrics(t, addr, 1, map[string]controllerSamples{projection: {ready: 1, success: float64(count)}})
	}
	check := func(t *testing.T, addr string, count int, stage runtimeCounts) {
		t.Helper()
		projected(t, addr, count)
		// Only projection uses the built-in workqueue registry.
		queueMetrics(t, addr, map[string]queueProgress{projection: {adds: count, taken: count, done: count}})
		stage.typed = true
		readRuntimeMetrics(addr).parse(t, map[string]runtimeCounts{
			projection: {workers: stage.workers, success: float64(count)}, typed: stage,
		}, true)
	}
	patch := func(a *reconcileAPI, rv, key string) request {
		a.t.Helper()
		a.get("same").ok(indexedConfig("same", rv))
		return operatorMutation(a, "PATCH", configsPath+"/same", object{"metadata": object{"resourceVersion": rv}, "data": object{"shard-" + key: "ready"}})
	}
	t.Run("promote-initial-and-dirty", func(t *testing.T) {
		a, w, held, addr := start(t, "", row(1, "hold", 0, ""), row(2, "initial", 0, ""), row(3, "promote", 0, ""))
		check(t, addr, 3, runtimeCounts{workers: 1, active: 1})
		for i, key := range []string{"peer", "promote", "hold", "tail", "hold"} {
			w.sendEvent("ADDED", row(4+i, key, 0, ""))
			projected(t, addr, 4+i)
		}
		held.reject(404)
		for _, key := range []string{"peer", "promote", "hold", "tail"} {
			a.get(key).reject(404)
		}
		last := a.get("initial")
		check(t, addr, 8, runtimeCounts{workers: 1, active: 1, success: 5})
		stopManager(a, syscall.SIGTERM, w, last)
	})
	t.Run("shard-identity-fifo-and-max", func(t *testing.T) {
		a, w, held, addr := start(t, annotation, row(1, "hold", 0, "40"), row(2, "initial", 0, "-1"))
		projected(t, addr, 2)
		const lo = int64(1 << 53)
		for i, offer := range []object{
			row(3, "same", lo, "-5"), row(4, "same", lo+1, "10"), row(5, "same", lo, "10"),
			row(6, "tail", 0, "10"), row(7, "same", lo+1, "2"), row(8, "normal", 0, "2147483648"),
		} {
			w.sendEvent("ADDED", offer)
			projected(t, addr, 3+i)
		}
		held.reject(404)
		// An upgrade joins the tail of its new class. A lower duplicate neither
		// demotes nor reorders a pending key. Only the exact shard is patched.
		patch(a, "first", "9007199254740993").ok(indexedConfig("same", "updated"))
		patch(a, "second", "9007199254740992").ok(indexedConfig("same", "done"))
		a.get("tail").reject(404)
		a.get("normal").reject(404)
		last := a.get("initial")
		check(t, addr, 8, runtimeCounts{workers: 1, active: 1, success: 5})
		stopManager(a, syscall.SIGTERM, w, last)
	})
	t.Run("busy-key-excluded-and-cancellation", func(t *testing.T) {
		a, w, held, addr := start(t, annotation+" --workers=2", row(1, "hold", 17, "0"))
		for i, key := range []string{"hold", "hold", "peer", "tail"} {
			p := "10"
			if key == "hold" {
				p = "50"
			}
			w.sendEvent("ADDED", row(i+2, key, 17, p))
			projected(t, addr, i+2)
		}
		// The second worker may have a separate REST mapper.
		peer := a.receive("GET", "second worker")
		if peer.Method == "GET" && peer.URL.Path == "/api/v1" {
			a.checkRequest(peer, nil)
			io.WriteString(peer.ResponseWriter, coreDiscovery)
			close(peer.done)
			peer = a.get("peer")
		}
		if peer.Method != "GET" || peer.URL.Path != configsPath+"/peer" {
			t.Fatalf("expected peer, got %s %s", peer.Method, peer.URL)
		}
		a.checkRequest(peer, nil)
		peer.reject(404)
		tail := a.get("tail")
		held.reject(404)
		follow := a.get("hold")
		w.sendEvent("ADDED", row(6, "queued", 1, "100"))
		check(t, addr, 6, runtimeCounts{workers: 2, active: 2, success: 2})
		stopManager(a, syscall.SIGINT, w, tail, follow)
	})
	t.Run("failed-attempt-promotes-ready-dirty-key", func(t *testing.T) {
		a, w, held, addr := start(t, annotation, row(1, "hold", 17, "20"))
		w.sendEvent("ADDED", row(2, "hold", 17, "-1"))
		w.sendEvent("ADDED", row(3, "peer", 1, "10"))
		projected(t, addr, 3)
		// The pending dirty offer is immediately ready. The rate-limited
		// retry contributes priority 20, and must not postpone that offer.
		held.reject(503)
		a.get("hold").reject(404)
		peer := a.get("peer")
		check(t, addr, 3, runtimeCounts{workers: 1, active: 1, success: 1, failures: 1})
		stopManager(a, syscall.SIGTERM, w, peer)
	})
	t.Run("conflict-then-queue-rate-retries", func(t *testing.T) {
		t.Parallel()
		a, w, held, addr := start(t, annotation, row(1, "hold", 0, "0"))
		w.sendEvent("ADDED", row(2, "same", 7, "13"))
		held.reject(404)
		first := patch(a, "old", "7")
		begin := time.Now()
		first.reject(409)
		for range 5 {
			retry := a.get("same")
			retry.ResponseWriter.Header().Set("Retry-After", "30")
			retry.reject(429)
		}
		fresh := patch(a, "fresh", "7")
		// The driver's exponential schedule is 5+10+20+40+80+160 ms.
		checkDelay(t, begin, 270*time.Millisecond, 6*time.Second)
		fresh.ok(indexedConfig("same", "done"))
		w.sendEvent("ADDED", row(3, "denied", 4, "1"))
		a.get("denied").reject(403)
		w.sendEvent("ADDED", row(4, "peer", 5, "2"))
		last := a.get("peer")
		check(t, addr, 4, runtimeCounts{workers: 1, active: 1, success: 2, failures: 7, terminal: 1})
		stopManager(a, syscall.SIGTERM, w, last)
	})
	t.Run("deadline-then-fresh-try", func(t *testing.T) {
		t.Parallel()
		a, w, held, addr := start(t, " --reconcile-timeout-ms=450", row(1, "hold", 0, ""))
		disconnected(t, held)
		retry := a.get("hold")
		check(t, addr, 1, runtimeCounts{workers: 1, active: 1, failures: 1, timeouts: 1})
		stopManager(a, syscall.SIGTERM, w, retry)
	})
	for name, opts := range map[string]string{
		"one-shot": queue, "bare": "--watch --concurrent-priority-queue", "empty": "--watch " + prefix,
		"root": "--watch " + prefix + projection, "wrong": "--watch " + prefix + "requests",
		"duplicate": watch + " " + queue, "fifo": "--watch --concurrent-queue=" + typed, "both": watch + " --concurrent-queue=" + typed,
		"bad-annotation": watch + " --priority-annotation=BAD/key", "duplicate-rank": watch + annotation + annotation,
		"attempts": watch + " --max-attempts=3", "retry-base": watch + " --retry-base-ms=10",
		"retry-max": watch + " --retry-max-ms=100", "retry-fast": watch + " --retry-fast-attempts=2",
		"retry-budget": watch + " --retry-qps=10 --retry-burst=2", "dispatch": watch + " --reconcile-qps=10 --reconcile-burst=2",
		"verify": watch + " --verify-after-ms=100",
	} {
		t.Run("reject-"+name, func(t *testing.T) { startRuntime(t, binary, projection, "dev "+opts, false).finish(true) })
	}
}
