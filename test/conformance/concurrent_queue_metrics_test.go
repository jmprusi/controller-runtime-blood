package conformance

import (
	"strconv"
	"syscall"
	"testing"
	"time"
)

// Check aggregate depth against actual work on a blocked worker, including
// the dirty entry which is ready but cannot be handed to a second worker.
func TestConcurrentQueueMetrics(t *testing.T) {
	binary := clientBinary(t)
	const (
		flag       = " --concurrent-queue-metrics"
		fifo       = " --concurrent-queue="
		priority   = " --concurrent-priority-queue="
		requests   = "requests"
		projection = "assignments"
		typed      = projection + "/typed"
		discovery  = "/apis/lab.example/v1"
		rank       = "ops.example/rank"
	)
	row := func(name, rv string, p int) object {
		obj := personObject(name, rv, object{"message": name + rv}, object{rank: strconv.Itoa(p)})
		obj["metadata"].(object)["uid"] = "id-" + name
		return obj
	}
	// The asynchronous gauges can lag an active key by a sampling interval.
	// Wait for a nonzero sample, requiring the two ages to agree for one job.
	active := func(t *testing.T, read func() *queueSample) *queueSample {
		t.Helper()
		until := time.Now().Add(3 * time.Second)
		for {
			s := read()
			if s.longest >= 0.1 && s.unfinished >= s.longest-0.01 && s.unfinished <= s.longest+0.01 {
				return s
			}
			if time.Now().After(until) {
				t.Fatalf("expected one active job: %+v", s)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	for name, driver := range map[string]string{"fifo": fifo, "priority": priority} {
		for _, host := range []string{"requests", "snapshot"} {
			t.Run(host+"-"+name+"-pending-and-dirty", func(t *testing.T) {
				t.Parallel()
				controller := requests
				snapshot := host == "snapshot"
				if snapshot {
					controller = "dev-sync"
				}
				opts := driver + controller + flag
				if driver == priority {
					opts += " --priority-annotation=" + rank
				}
				var a *reconcileAPI
				var addr string
				if snapshot {
					a, _, addr = observedManager(t, binary, devController+sharedFlags+opts, true)
					a.discover(discovery, groupDiscovery, people)
					a.page("").ok(personList("init"))
				} else {
					a, addr = observedRequests(t, binary, opts)
					a.expect("GET", people, nil).ok(personList("init"))
				}
				wait := func(rv string) request { return a.scopedWatches(map[string]watchScope{rv: {people, snapshot}})[rv] }
				issue := func(keyName, rv string) request {
					if snapshot {
						return a.patch(keyName, rv, object{key: keyName + rv})
					}
					return a.get(keyName)
				}
				read := func(p queueProgress) *queueSample {
					t.Helper()
					return queueMetricsFor(t, addr, map[string]queueProgress{controller: p}, controller)[controller]
				}
				w := wait("init")
				read(queueProgress{})
				w.sendEvent("ADDED", row("busy", "1", 2))
				held := issue("busy", "1")
				w.sendEvent("ADDED", row("other", "2", -4))
				read(queueProgress{adds: 2, taken: 1})
				quietResync(t, a, 100*time.Millisecond)
				w.sendEvent("MODIFIED", row("other", "3", 9))
				w.sendEvent("MODIFIED", row("other", "4", 1))
				w.sendEvent("MODIFIED", row("busy", "5", 3))
				w.sendEvent("MODIFIED", row("busy", "6", 3))
				close(w.done)
				next := wait("6")
				s := active(t, func() *queueSample { return read(queueProgress{adds: 3, taken: 1}) })
				if s.depth[""] != 2 {
					t.Fatalf("expected one waiting key and one dirty key: %+v", s)
				}
				held.ok(row("busy", "1", 2))
				peer := issue("other", "4")
				s = read(queueProgress{adds: 3, taken: 2, done: 1})
				if s.depth[""] != 1 || s.worked < 0.08 || s.waited < 0.08 {
					t.Fatalf("lost age across promotion or completion: %+v", s)
				}
				peer.ok(row("other", "4", 1))
				issue("busy", "6").ok(row("busy", "6", 3))
				read(queueProgress{adds: 3, taken: 3, done: 3})
				want := controllerSamples{ready: 1, success: 3}
				if snapshot {
					want.patches = 3
				}
				managerMetrics(t, addr, 1, map[string]controllerSamples{controller: want})
				stopManager(a, syscall.SIGTERM, next)
			})
		}
		t.Run(name+"-delays-and-retries", func(t *testing.T) {
			t.Parallel()
			a, addr := observedRequests(t, binary, flag+driver+requests+" --verify-after-ms=1000")
			a.expect("GET", people, nil).ok(personList("root"))
			w := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
			read := func(p queueProgress) *queueSample {
				t.Helper()
				return queueMetricsFor(t, addr, map[string]queueProgress{requests: p}, requests)[requests]
			}
			w.sendEvent("ADDED", ownerRoot("verify"))
			first := a.get("verify")
			start := time.Now()
			first.ok(ownerRoot("verify"))
			// Scheduling a positive delay advances retries, but only the later
			// transition to a ready key advances adds and records the queue delay.
			read(queueProgress{adds: 1, retries: 1, taken: 1, done: 1})
			second := a.get("verify")
			checkDelay(t, start, 930*time.Millisecond, 3*time.Second)
			read(queueProgress{adds: 2, retries: 1, taken: 2, done: 1})
			second.reject(503)
			third := a.get("verify")
			read(queueProgress{adds: 3, retries: 2, taken: 3, done: 2})
			third.reject(404)
			read(queueProgress{adds: 3, retries: 2, taken: 3, done: 3})
			stopManager(a, syscall.SIGTERM, w)
		})
	}
	t.Run("two-running-ages", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, flag+fifo+requests+" --workers=2")
		a.expect("GET", people, nil).ok(personList("root"))
		w := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
		w.sendEvent("ADDED", row("left", "1", 0))
		left := a.get("left")
		w.sendEvent("ADDED", row("right", "2", 0))
		right := a.get("right")
		read := func(done int) *queueSample {
			t.Helper()
			return queueMetricsFor(t, addr, map[string]queueProgress{requests: {adds: 2, taken: 2, done: done}}, requests)[requests]
		}
		// Two active keys contribute to the total; longest measures only one.
		until := time.Now().Add(3 * time.Second)
		var age float64
		for {
			s := read(0)
			if s.longest >= 0.1 && s.unfinished >= s.longest+0.08 && s.unfinished <= 2*s.longest+0.015 {
				age = s.unfinished
				break
			}
			if time.Now().After(until) {
				t.Fatalf("expected two active jobs: %+v", s)
			}
			time.Sleep(20 * time.Millisecond)
		}
		left.reject(404)
		right.reject(404)
		if s := read(2); s.worked+0.01 < age {
			t.Fatalf("completed work below sampled unfinished total %g: %+v", age, s)
		}
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("failed-while-dirty", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, flag+priority+requests)
		a.expect("GET", people, nil).ok(personList("root"))
		w := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
		read := func(p queueProgress) {
			t.Helper()
			queueMetricsFor(t, addr, map[string]queueProgress{requests: p}, requests)
		}
		w.sendEvent("ADDED", row("busy", "1", 0))
		first := a.get("busy")
		w.sendEvent("MODIFIED", row("busy", "2", 0))
		read(queueProgress{adds: 2, taken: 1})
		first.reject(503)
		// The rate-limited Add counts even though there is already an earlier
		// ready offer for the same key. It cannot create a second timer.
		retry := a.get("busy")
		read(queueProgress{adds: 2, retries: 1, taken: 2, done: 1})
		retry.reject(404)
		quietResync(t, a, 100*time.Millisecond)
		read(queueProgress{adds: 2, retries: 1, taken: 2, done: 2})
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("typed-and-projection", func(t *testing.T) {
		t.Parallel()
		l := loopback(t)
		addr := l.Addr().String()
		l.Close()
		a := startRuntime(t, binary, projection, "dev --watch"+priority+typed+flag+" "+metricsFlag+addr, false)
		a.discover(discovery, assignmentDiscovery, configsPath)
		a.expect("GET", assignmentPath, nil).ok(assignmentList("start", assignmentRoot("first", "1", "held", 7)))
		w, held := assignmentBootstrap(a, "start", "held", true)
		check := func(count int, stage queueProgress) {
			t.Helper()
			queueMetricsFor(t, addr, map[string]queueProgress{projection: {adds: count, taken: count, done: count}, typed: stage}, typed)
		}
		check(1, queueProgress{adds: 1, taken: 1})
		// Different roots can project onto the same exact opaque key. The
		// root's numeric priority series must stay separate from the typed depth.
		for i, keyName := range []string{"held", "held", "peer", "peer"} {
			id := strconv.Itoa(i + 2)
			w.sendEvent("ADDED", assignmentRoot("source-"+id, id, keyName, 7))
		}
		check(5, queueProgress{adds: 3, taken: 1})
		held.reject(404)
		a.get("held").reject(404)
		peer := a.get("peer")
		check(5, queueProgress{adds: 3, taken: 3, done: 2})
		peer.reject(503)
		retry := a.get("peer")
		check(5, queueProgress{adds: 4, taken: 4, done: 3, retries: 1})
		retry.reject(404)
		check(5, queueProgress{adds: 4, taken: 4, done: 4, retries: 1})
		stopManager(a, syscall.SIGTERM, w)
	})
	const req = personVersion + " Person dev --watch"
	for host, args := range map[string][2]string{"requests": {req, fifo + requests}, "manager": {devController + sharedFlags, priority + "dev-sync"}, "assignments": {"dev --watch", priority + typed}} {
		for name, extra := range map[string]string{"no-listener": args[1] + flag, "disabled": args[1] + flag + " " + metricsFlag + "0", "no-queue": flag + " " + metricsFlag + "127.0.0.1:12345", "duplicate": args[1] + flag + flag + " " + metricsFlag + "127.0.0.1:12345", "assigned": args[1] + flag + "=true " + metricsFlag + "127.0.0.1:12345"} {
			t.Run("invalid-"+host+"-"+name, func(t *testing.T) {
				startRuntime(t, binary, host, args[0]+extra, false).finish(true)
			})
		}
	}
}
