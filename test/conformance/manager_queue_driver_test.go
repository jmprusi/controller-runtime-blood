package conformance

import (
	"bytes"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Exercise the replacement queue at the controller boundary. Observe
// dispatches on the API server and use completed feeds or queue counters as
// barriers, so a held worker cannot race ahead of the events under test.
func TestManagerQueueDriver(t *testing.T) {
	binary := clientBinary(t)
	const (
		reader    = "--controller=reader,lab.example/v1,Person,dev,requests"
		manager   = reader + sharedFlags
		discovery = "/apis/lab.example/v1"
		flag      = " --queue-driver="
		bounded   = flag + "reader,bounded-fifo,"
		fifo      = flag + "dev-sync,bounded-fifo,"
		private   = "private-rejected-key"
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
	start := func(t *testing.T, opts string) (*reconcileAPI, string, request) {
		t.Helper()
		a, _, addr := observedManager(t, binary, manager+bounded+opts, true)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("root"))
		return a, addr, watch(a, "root")
	}
	progress := func(t *testing.T, addr string, want queueProgress) {
		t.Helper()
		s := queueMetrics(t, addr, map[string]queueProgress{"reader": want})["reader"]
		if len(s.depth) != 1 || s.depth["0"] != want.adds-want.taken {
			t.Fatalf("expected a single FIFO priority class, got %+v", s)
		}
	}
	overflow := func(a *reconcileAPI, active ...request) {
		a.t.Helper()
		a.failed("workqueue")
		if bytes.Contains(a.output, []byte(private)) {
			a.t.Fatal("overflow exposed rejected key")
		}
		for _, r := range active {
			disconnected(a.t, r)
		}
	}

	t.Run("fifo-and-one-dirty-followup", func(t *testing.T) {
		a, addr, r := start(t, "4")
		r.sendEvent("ADDED", item("busy", "1"))
		held := a.get("busy")
		r.sendEvent("ADDED", item("a", "2"))
		r.sendEvent("ADDED", item("b", "3"))
		r.sendEvent("MODIFIED", item("a", "4"))
		r.sendEvent("ADDED", item("c", "5"))
		// At capacity, duplicates of running and queued keys do not
		// allocate another slot. A queued key retains its position.
		r.sendEvent("MODIFIED", item("busy", "6"))
		r.sendEvent("MODIFIED", item("busy", "7"))
		r.sendEvent("MODIFIED", item("b", "8"))
		close(r.done)
		resumed := watch(a, "8")
		progress(t, addr, queueProgress{adds: 4, taken: 1})
		held.reject(404)
		for _, k := range []string{"a", "b", "c", "busy"} {
			a.get(k).reject(404)
		}
		progress(t, addr, queueProgress{adds: 5, taken: 5, done: 5})
		managerMetrics(t, addr, 1, map[string]controllerSamples{"reader": {ready: 1, success: 5}})
		stopManager(a, syscall.SIGTERM, resumed)
	})
	t.Run("parallel-workers-never-share-a-key", func(t *testing.T) {
		a, addr, r := start(t, "2 --workers=2")
		r.sendEvent("ADDED", item("left", "1"))
		left := a.get("left")
		r.sendEvent("MODIFIED", item("left", "2"))
		r.sendEvent("MODIFIED", item("left", "3"))
		r.sendEvent("ADDED", item("right", "4"))
		right := a.get("right")
		progress(t, addr, queueProgress{adds: 2, taken: 2})
		managerMetrics(t, addr, 1, map[string]controllerSamples{"reader": {ready: 1, active: 2}})
		right.reject(404)
		progress(t, addr, queueProgress{adds: 2, taken: 2, done: 1})
		r.sendEvent("ADDED", item("new", "5"))
		fresh := a.get("new")
		left.reject(404)
		again := a.get("left")
		progress(t, addr, queueProgress{adds: 4, taken: 4, done: 2})
		stopManager(a, syscall.SIGINT, r, again, fresh)
	})
	t.Run("relist-retains-running-and-ready", func(t *testing.T) {
		a, addr, r := start(t, "3")
		busy := item("busy", "1")
		r.sendEvent("ADDED", busy)
		held := a.get("busy")
		r.sendEvent("ADDED", item("queued", "2"))
		progress(t, addr, queueProgress{adds: 2, taken: 1})
		r.sendEvent("ERROR", exchange{}.reject(410).response)
		close(r.done)
		// The missing queued key must still be delivered once, ahead
		// of the new key. The unchanged running key has no follow-up.
		a.expect("GET", people, nil).ok(personList("fresh", busy, item("new", "3")))
		resumed := watch(a, "fresh")
		progress(t, addr, queueProgress{adds: 3, taken: 1})
		held.reject(404)
		a.get("queued").reject(404)
		a.get("new").reject(404)
		progress(t, addr, queueProgress{adds: 3, taken: 3, done: 3})
		stopManager(a, syscall.SIGTERM, resumed)
	})
	t.Run("shared-feed-warm-takeover", func(t *testing.T) {
		// One physical source, two independent queues. Only the default
		// controller should move the live key ahead of the snapshot.
		args := electionArgs + " --cache --share-informers --leader-election-warmup " + ownerController + fifo + "2"
		a, _, addr := observedManager(t, binary, args, true)
		for range 2 {
			a.discover(discovery, groupDiscovery, people)
		}
		acquire, page := warmupInitial(a, url.Values{"labelSelector": {label + "=true"}})
		snapshot := personObject("initial", "1", object{"message": "first", "owner": "left"}, nil)
		live := personObject("live", "2", object{"message": "second", "owner": "right"}, nil)
		page.ok(personList("root", snapshot))
		s := a.watch("root")
		s.sendEvent("ADDED", live)
		close(s.done)
		next := a.watch("2")
		stats := queueMetrics(t, addr, map[string]queueProgress{"dev-sync": {adds: 2}, "owners": {adds: 2}})
		custom, ordinary := stats["dev-sync"], stats["owners"]
		if len(custom.depth) != 1 || custom.depth["0"] != 2 || ordinary.depth["-100"] != 1 || ordinary.depth["0"] != 1 {
			t.Fatalf("mixed queues shared priority state: %v vs %v", custom.depth, ordinary.depth)
		}
		acquire.reject(404)
		create, mine := a.leaseWrite("", "elected", 15, 0, "")
		create.reply(exchange{status: 201, response: mine})
		x, y := a.receive("PATCH", "first dispatch"), a.receive("PATCH", "peer dispatch")
		if x.URL.Path == people+"/live" {
			x, y = y, x
		}
		if x.Method != "PATCH" || y.Method != "PATCH" || x.URL.Path != people+"/initial" || y.URL.Path != people+"/live" {
			t.Fatalf("unexpected first dispatches %s %s and %s %s", x.Method, x.URL, y.Method, y.URL)
		}
		a.checkRequest(x, nil)
		a.checkRequest(y, nil)
		checkPatch(t, x.Request, object{"metadata": object{"resourceVersion": "1", "annotations": object{key: "first"}}})
		checkPatch(t, y.Request, object{"metadata": object{"resourceVersion": "2", "annotations": object{ownerKey: "right"}}})
		x.ok(snapshot)
		a.patch("live", "2", object{key: "second"}).ok(live)
		y.ok(live)
		a.patch("initial", "1", object{ownerKey: "left"}).ok(snapshot)
		queueMetrics(t, addr, map[string]queueProgress{"dev-sync": {adds: 2, taken: 2, done: 2}, "owners": {adds: 2, taken: 2, done: 2}})
		stopManager(a, syscall.SIGTERM, next)
	})
	t.Run("independent-drivers-one-feed", func(t *testing.T) {
		const peer = " --controller=peer,lab.example/v1,Person,dev,requests"
		args := manager + peer + bounded + "1" + flag + "peer,bounded-fifo,1"
		a, _, addr := observedManager(t, binary, args, true)
		for range 2 {
			a.discover(discovery, groupDiscovery, people)
		}
		a.expect("GET", people, nil).ok(personList("root"))
		r := watch(a, "root")
		r.sendEvent("ADDED", item("same", "1"))
		x, y := a.get("same"), a.get("same")
		queueMetrics(t, addr, map[string]queueProgress{"reader": {adds: 1, taken: 1}, "peer": {adds: 1, taken: 1}})
		x.reject(404)
		y.reject(404)
		queueMetrics(t, addr, map[string]queueProgress{"reader": {adds: 1, taken: 1, done: 1}, "peer": {adds: 1, taken: 1, done: 1}})
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("retry-floor-budget-and-terminal", func(t *testing.T) {
		t.Parallel()
		a, addr, r := start(t, "2 --retry-base-ms=20 --max-attempts=2")
		r.sendEvent("ADDED", item("slow", "1"))
		first := a.get("slow")
		first.ResponseWriter.Header().Set("Retry-After", "1")
		begin := time.Now()
		first.reject(429)
		progress(t, addr, queueProgress{adds: 1, retries: 1, taken: 1, done: 1})
		r.sendEvent("MODIFIED", item("slow", "2"))
		r.sendEvent("ADDED", item("terminal", "3"))
		a.get("terminal").reject(400)
		progress(t, addr, queueProgress{adds: 2, retries: 1, taken: 2, done: 2})
		again := a.get("slow")
		checkDelay(t, begin, 930*time.Millisecond, 2200*time.Millisecond)
		again.reject(503)
		progress(t, addr, queueProgress{adds: 3, retries: 1, taken: 3, done: 3})
		readRuntimeMetrics(addr).parse(t, map[string]runtimeCounts{"reader": {workers: 1, failures: 3, terminal: 1}}, true)
		// Both exhausted and terminal keys must release their capacity.
		r.sendEvent("ADDED", item("left", "4"))
		left := a.get("left")
		r.sendEvent("ADDED", item("right", "5"))
		progress(t, addr, queueProgress{adds: 5, retries: 1, taken: 4, done: 3})
		stopManager(a, syscall.SIGTERM, left, r)
	})
	t.Run("preempt-successful-delay", func(t *testing.T) {
		a, addr, r := start(t, "1 --verify-after-ms=30000")
		p := item("verify", "1")
		r.sendEvent("ADDED", p)
		a.get("verify").ok(p)
		progress(t, addr, queueProgress{adds: 1, retries: 1, taken: 1, done: 1})
		r.sendEvent("MODIFIED", item("verify", "2"))
		a.get("verify").reject(404)
		progress(t, addr, queueProgress{adds: 2, retries: 1, taken: 2, done: 2})
		readRuntimeMetrics(addr).parse(t, map[string]runtimeCounts{"reader": {workers: 1, success: 1, delayed: 1}}, true)
		r.sendEvent("ADDED", item("other", "3"))
		stopManager(a, syscall.SIGTERM, r, a.get("other"))
	})
	t.Run("promote-while-busy", func(t *testing.T) {
		t.Parallel()
		a, addr, r := start(t, "3 --verify-after-ms=250")
		p := item("verify", "1")
		r.sendEvent("ADDED", p)
		first := a.get("verify")
		begin := time.Now()
		first.ok(p)
		r.sendEvent("ADDED", item("busy", "2"))
		held := a.get("busy")
		// Expiration grants a FIFO position even when no worker is
		// available. A later arrival cannot overtake the promoted key.
		progress(t, addr, queueProgress{adds: 3, retries: 1, taken: 2, done: 1})
		checkDelay(t, begin, 220*time.Millisecond, 1500*time.Millisecond)
		r.sendEvent("ADDED", item("fresh", "3"))
		progress(t, addr, queueProgress{adds: 4, retries: 1, taken: 2, done: 1})
		held.reject(404)
		a.get("verify").reject(404)
		a.get("fresh").reject(404)
		progress(t, addr, queueProgress{adds: 4, retries: 1, taken: 4, done: 4})
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("ready-before-dispatch-token", func(t *testing.T) {
		t.Parallel()
		a, addr, r := start(t, "1 --verify-after-ms=120 --reconcile-qps=1 --reconcile-burst=1")
		p := item("verify", "1")
		r.sendEvent("ADDED", p)
		first := a.get("verify")
		begin := time.Now()
		first.ok(p)
		// The one-second dispatch gate delays the GET, not admission
		// of the expired verification into the ready queue.
		progress(t, addr, queueProgress{adds: 2, retries: 1, taken: 1, done: 1})
		verify := a.get("verify")
		checkDelay(t, begin, 850*time.Millisecond, 2*time.Second)
		verify.reject(404)
		progress(t, addr, queueProgress{adds: 2, retries: 1, taken: 2, done: 2})
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("timeout-then-retry", func(t *testing.T) {
		t.Parallel()
		a, addr, r := start(t, "1 --reconcile-timeout-ms=400 --retry-base-ms=100 --max-attempts=2")
		r.sendEvent("ADDED", item("slow", "1"))
		stalled := a.get("slow")
		disconnected(t, stalled)
		a.get("slow").reject(404)
		progress(t, addr, queueProgress{adds: 2, retries: 1, taken: 2, done: 2})
		readRuntimeMetrics(addr).parse(t, map[string]runtimeCounts{"reader": {workers: 1, failures: 1, timeouts: 1, success: 1}}, true)
		stopManager(a, syscall.SIGTERM, r)
	})
	for mode, opts := range map[string]string{
		"in-flight": "1", "pending": "2", "retry": "1 --retry-base-ms=30000", "after": "1 --verify-after-ms=30000",
	} {
		t.Run("capacity-"+mode, func(t *testing.T) {
			a, addr, r := start(t, opts+" --isolate-errors")
			first := item("active", "1")
			r.sendEvent("ADDED", first)
			worker := a.get("active")
			held := []request{r}
			switch mode {
			case "in-flight":
				held = append(held, worker)
			case "pending":
				held = append(held, worker)
				r.sendEvent("ADDED", item("pending", "2"))
				progress(t, addr, queueProgress{adds: 2, taken: 1})
			case "retry", "after":
				if mode == "retry" {
					worker.reject(503)
				} else {
					worker.ok(first)
				}
				progress(t, addr, queueProgress{adds: 1, retries: 1, taken: 1, done: 1})
			}
			r.sendEvent("ADDED", item(private, "3"))
			overflow(a, held...)
		})
	}
	t.Run("standby-overflow", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", electionArgs+" --cache --share-informers --leader-election-warmup"+fifo+"1", false)
		a.discover(discovery, groupDiscovery, people)
		acquire, page := warmupInitial(a, url.Values{"labelSelector": {label + "=true"}})
		page.ok(personList("root", repairTarget("dev")))
		stream := a.watch("root")
		stream.sendEvent("ADDED", personObject(private, "3", object{"message": "overflow"}, nil))
		overflow(a, acquire, stream)
	})
	t.Run("same-name-distinct-namespaces", func(t *testing.T) {
		args := strings.Replace(reader, ",dev,", ",*,", 1) + sharedFlags + bounded + "100000 --workers=2"
		a := startRuntime(t, binary, "manager", args, true)
		a.discover(discovery, groupDiscovery, allPeople)
		a.expect("GET", allPeople, nil).ok(personList("all"))
		w := a.scopedWatches(map[string]watchScope{"all": {allPeople, false}})["all"]
		w.sendEvent("ADDED", inNamespace("dev", item("same", "1")))
		left := scopedPeople(a, "dev").get("same")
		w.sendEvent("ADDED", inNamespace("prod", item("same", "1")))
		right := scopedPeople(a, "prod").get("same")
		stopManager(a, syscall.SIGTERM, w, left, right)
	})
	for name, opts := range map[string]string{
		"missing-key":     manager + flag + ",bounded-fifo,1",
		"unknown":         manager + flag + "other,bounded-fifo,1",
		"mode":            manager + flag + "reader,fifo,1",
		"short":           manager + flag + "reader,bounded-fifo",
		"extra":           manager + bounded + "1,extra",
		"empty":           manager + bounded,
		"zero":            manager + bounded + "0",
		"negative":        manager + bounded + "-1",
		"plus":            manager + bounded + "+1",
		"fraction":        manager + bounded + "1.5",
		"limit":           manager + bounded + "100001",
		"duplicate":       manager + bounded + "1" + bounded + "2",
		"priority-before": manager + " --priority-annotation=urgency" + bounded + "1",
		"priority-after":  devController + sharedFlags + fifo + "1 --priority-annotation=urgency",
		"no-shared":       devController + informerFlags + fifo + "1",
		"no-cache":        devController + " --watch" + fifo + "1",
		"one-shot":        devController + " --cache" + fifo + "1",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", opts, false).finish(true)
		})
	}
}
