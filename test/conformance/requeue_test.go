package conformance

import (
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestRequeueUntilLabel(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope = personVersion + " Person dev "
		key   = "ops.example/exported"
		poll  = "--requeue-until-label=" + key + "="
	)
	item := func(rv string, labels ...string) object {
		p := ownerRoot("kai")
		m := p["metadata"].(object)
		m["resourceVersion"] = rv
		delete(m, "labels")
		if len(labels) != 0 {
			m["labels"] = object{key: labels[0]}
		}
		return p
	}
	quiet := func(a *reconcileAPI, d time.Duration) {
		a.t.Helper()
		select {
		case extra := <-a.requests:
			a.t.Fatalf("unexpected %s after polling stopped", extra.URL)
		case <-a.exited:
			a.t.Fatalf("watch exited: %s", a.output)
		case <-time.After(d):
		}
	}
	watch := func(a *reconcileAPI) request {
		a.t.Helper()
		a.expect("GET", people, nil).ok(personList("root"))
		return a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
	}

	t.Run("snapshot-poll-backoff-and-reset", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, poll+"yes --retry-base-ms=100 --retry-max-ms=500 --retry-fast-attempts=1 --max-attempts=1")
		// The snapshot appears ready, but the live read has no label yet.
		a.expect("GET", people, nil).ok(personList("root", item("1", "yes")))
		stream := dynamicSynced(a, people, "root", item("2"))
		second := a.get("kai")
		begin := time.Now()
		second.ok(item("3", "no"))
		checkRequestMetrics(t, addr, runtimeCounts{requeue: 2}, 0)
		// A new snapshot can't preempt a rate-limited poll. Another key
		// must still run immediately, even with one worker.
		stream.sendEvent("MODIFIED", item("4", "yes"))
		stream.sendEvent("ADDED", ownerRoot("peer"))
		a.get("peer").reject(404)
		third := a.get("kai")
		checkDelay(t, begin, 460*time.Millisecond, time.Second)
		third.ok(item("5", "yes"))
		checkRequestMetrics(t, addr, runtimeCounts{requeue: 2, success: 2}, 0)
		quiet(a, 560*time.Millisecond)

		stream.sendEvent("MODIFIED", item("6"))
		again := a.get("kai")
		begin = time.Now()
		again.ok(item("6"))
		reset := a.get("kai")
		checkDelay(t, begin, 80*time.Millisecond, 350*time.Millisecond)
		reset.ok(item("7", "yes"))
		checkRequestMetrics(t, addr, runtimeCounts{requeue: 3, success: 3}, 0)
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("retry-after-and-error-budget", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, poll+"yes --retry-base-ms=40 --retry-max-ms=100 --max-attempts=2")
		stream := watch(a)
		stream.sendEvent("ADDED", item("1"))
		a.get("kai").reject(503)
		// A successful poll interrupts the sequence of errors. The next
		// error gets its own retry despite the two-attempt limit.
		a.get("kai").ok(item("2"))
		limited := a.get("kai")
		limited.ResponseWriter.Header().Set("Retry-After", "1")
		begin := time.Now()
		limited.reject(429)
		last := a.get("kai")
		checkDelay(t, begin, 950*time.Millisecond, 2*time.Second)
		last.reject(400)
		checkRequestMetrics(t, addr, runtimeCounts{requeue: 1, failures: 3, terminal: 1}, 2)
		quiet(a, 200*time.Millisecond)
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("metadata-empty-value", func(t *testing.T) {
		a, addr := observedRequests(t, binary, poll+" --metadata-only --retry-base-ms=80 --retry-max-ms=80")
		expectAccept(t, a.expect("GET", people, nil), acceptPartialList).ok(partialList("root"))
		stream := expectAccept(t, a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"], acceptPartial)
		stream.sendEvent("ADDED", partialObject(item("1")))
		expectAccept(t, a.get("kai"), acceptPartial).ok(partialObject(item("2")))
		expectAccept(t, a.get("kai"), acceptPartial).ok(partialObject(item("3", "")))
		checkRequestMetrics(t, addr, runtimeCounts{requeue: 1, success: 1}, 0)
		quiet(a, 170*time.Millisecond)
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("delete-stops-poll", func(t *testing.T) {
		a, addr := observedRequests(t, binary, poll+"yes --retry-base-ms=200 --retry-max-ms=200")
		stream := watch(a)
		stream.sendEvent("ADDED", item("1"))
		a.get("kai").ok(item("1"))
		checkRequestMetrics(t, addr, runtimeCounts{requeue: 1}, 0)
		stream.sendEvent("DELETED", item("2"))
		a.get("kai").reject(404)
		checkRequestMetrics(t, addr, runtimeCounts{requeue: 1, success: 1}, 0)
		quiet(a, 310*time.Millisecond)
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("cancel-pending", func(t *testing.T) {
		a, addr := observedRequests(t, binary, poll+"yes --retry-base-ms=30000")
		stream := watch(a)
		stream.sendEvent("ADDED", item("1"))
		a.get("kai").ok(item("1"))
		checkRequestMetrics(t, addr, runtimeCounts{requeue: 1}, 0)
		stopManager(a, syscall.SIGINT, stream)
	})

	for name, flags := range map[string]string{
		"one-shot": poll + "yes", "duplicate": "--watch " + poll + "yes " + poll + "no",
		"requeue-after": "--watch " + poll + "yes --verify-after-ms=100",
		"no-value":      "--watch --requeue-until-label", "no-equals": "--watch --requeue-until-label=ready",
		"empty-key": "--watch --requeue-until-label==yes", "prefix": "--watch --requeue-until-label=BAD/ready=yes",
		"comparison": "--watch " + poll + "=yes", "not-equal": "--watch --requeue-until-label=ready!=yes",
		"multiple": "--watch " + poll + "yes,team=ops", "invalid-value": "--watch " + poll + "-bad",
		"long-value": "--watch " + poll + strings.Repeat("x", 64),
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "requests", scope+flags, false).finish(true)
		})
	}
}
