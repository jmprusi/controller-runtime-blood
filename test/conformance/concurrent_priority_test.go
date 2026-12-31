package conformance

import (
	"bytes"
	"net/url"
	"syscall"
	"testing"
	"time"
)

// Hold the only worker, offer a known sequence, and use the next watch
// cursor as a barrier. The same schedule must select the same keys for
// request callbacks (live GET) and object callbacks (snapshot PATCH).
func TestConcurrentPriorityQueue(t *testing.T) {
	binary := clientBinary(t)
	const (
		queue      = "--concurrent-priority-queue="
		requests   = queue + "requests"
		manager    = devController + sharedFlags + " " + queue + "dev-sync"
		rank       = "ops.example/priority"
		annotation = " --priority-annotation=" + rank
		group      = "/apis/lab.example/v1"
	)
	row := func(name, rv, priority string) object {
		p := personObject(name, rv, object{"message": name + rv}, nil)
		meta := p["metadata"].(object)
		meta["uid"] = "id-" + name
		if priority != "" {
			meta["annotations"] = object{rank: priority}
		}
		return p
	}
	for _, mode := range []string{"requests", "snapshot"} {
		snapshot := mode == "snapshot"
		start := func(t *testing.T, opts string, items ...object) (*reconcileAPI, string) {
			t.Helper()
			if snapshot {
				a, _, addr := observedManager(t, binary, manager+opts, true)
				a.discover(group, groupDiscovery, people)
				a.page("").ok(personList("root", items...))
				return a, addr
			}
			a, addr := observedRequests(t, binary, requests+opts)
			a.expect("GET", people, nil).ok(personList("root", items...))
			return a, addr
		}
		watch := func(a *reconcileAPI, rv string) request {
			a.t.Helper()
			return a.scopedWatches(map[string]watchScope{rv: {people, snapshot}})[rv]
		}
		next := func(a *reconcileAPI, name, rv string) request {
			a.t.Helper()
			if snapshot {
				return a.patch(name, rv, object{key: name + rv})
			}
			return a.get(name)
		}
		finish := func(a *reconcileAPI, name, rv string) {
			a.t.Helper()
			next(a, name, rv).ok(row(name, rv, ""))
		}
		metrics := func(t *testing.T, addr string, want controllerSamples) {
			t.Helper()
			controller := "requests"
			if snapshot {
				controller = "dev-sync"
				want.patches = want.success
			}
			want.ready = 1
			managerMetrics(t, addr, 1, map[string]controllerSamples{controller: want})
			for line := range bytes.Lines(readRuntimeMetrics(addr).body) {
				if bytes.HasPrefix(line, []byte("workqueue_")) {
					t.Fatalf("unregistered queue sample: %s", line)
				}
			}
		}
		initial := func(t *testing.T, a *reconcileAPI) (request, request) {
			t.Helper()
			held, w := a.receive("GET", "watch or initial work"), a.receive("GET", "watch or initial work")
			if held.URL.Path == people {
				held, w = w, held
			}
			query := url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {"root"}}
			method := "GET"
			if snapshot {
				method = "PATCH"
				query.Set("labelSelector", label+"=true")
			}
			if held.Method != method || held.URL.Path != people+"/busy" || w.Method != "GET" || w.URL.Path != people {
				t.Fatalf("unexpected initial work %s %s and %s %s", held.Method, held.URL, w.Method, w.URL)
			}
			a.checkRequest(held, nil)
			a.checkRequest(w, query)
			if snapshot {
				checkPatch(t, held.Request, object{"metadata": object{"resourceVersion": "1", "annotations": object{key: "busy1"}}})
			}
			return held, w
		}
		t.Run(mode+"-annotation-replaces-initial-class", func(t *testing.T) {
			a, addr := start(t, annotation, row("busy", "1", "50"), row("negative", "2", "-5"), row("unranked", "3", ""))
			held, w := initial(t, a)
			w.sendEvent("ADDED", row("live", "4", "-1"))
			close(w.done)
			resumed := watch(a, "4")
			held.ok(row("busy", "1", "50"))
			finish(a, "unranked", "3")
			finish(a, "live", "4")
			finish(a, "negative", "2")
			metrics(t, addr, controllerSamples{success: 4})
			stopManager(a, syscall.SIGTERM, resumed)
		})
		t.Run(mode+"-live-promotes-initial", func(t *testing.T) {
			a, addr := start(t, "", row("busy", "1", ""), row("initial", "2", ""), row("promote", "3", ""))
			held, w := initial(t, a)
			w.sendEvent("ADDED", row("peer", "4", ""))
			w.sendEvent("MODIFIED", row("promote", "5", ""))
			w.sendEvent("MODIFIED", row("busy", "6", ""))
			w.sendEvent("ADDED", row("tail", "7", ""))
			w.sendEvent("MODIFIED", row("busy", "8", ""))
			close(w.done)
			resumed := watch(a, "8")
			metrics(t, addr, controllerSamples{active: 1})
			held.ok(row("busy", "1", ""))
			finish(a, "peer", "4")
			finish(a, "promote", "5")
			finish(a, "busy", "8")
			finish(a, "tail", "7")
			finish(a, "initial", "2")
			metrics(t, addr, controllerSamples{success: 6})
			stopManager(a, syscall.SIGTERM, resumed)
		})
		t.Run(mode+"-promotion-ties-and-latest-image", func(t *testing.T) {
			a, addr := start(t, annotation)
			w := watch(a, "root")
			w.sendEvent("ADDED", row("hold", "1", "0"))
			held := next(a, "hold", "1")
			w.sendEvent("ADDED", row("promote", "2", "1"))
			w.sendEvent("ADDED", row("peer", "3", "9"))
			w.sendEvent("MODIFIED", row("promote", "4", "9"))
			w.sendEvent("ADDED", row("tail", "5", "9"))
			w.sendEvent("MODIFIED", row("promote", "6", "-20"))
			w.sendEvent("MODIFIED", row("peer", "7", "9"))
			w.sendEvent("ADDED", row("medium", "8", "2"))
			w.sendEvent("ADDED", row("negative", "9", "-2147483648"))
			w.sendEvent("ADDED", row("missing", "10", ""))
			w.sendEvent("ADDED", row("invalid", "11", "2147483648"))
			w.sendEvent("ADDED", row("highest", "12", "2147483647"))
			close(w.done)
			resumed := watch(a, "12")
			held.ok(row("hold", "1", "0"))
			for _, p := range [][2]string{{"highest", "12"}, {"peer", "7"}, {"promote", "6"}, {"tail", "5"}, {"medium", "8"}, {"missing", "10"}, {"invalid", "11"}, {"negative", "9"}} {
				finish(a, p[0], p[1])
			}
			metrics(t, addr, controllerSamples{success: 9})
			stopManager(a, syscall.SIGTERM, resumed)
		})
		t.Run(mode+"-locked-dirty-and-cancel", func(t *testing.T) {
			a, addr := start(t, annotation+" --workers=2")
			w := watch(a, "root")
			w.sendEvent("ADDED", row("busy", "1", "0"))
			busy := next(a, "busy", "1")
			w.sendEvent("MODIFIED", row("busy", "2", "30"))
			w.sendEvent("MODIFIED", row("busy", "3", "-1"))
			w.sendEvent("ADDED", row("peer", "4", "5"))
			peer := next(a, "peer", "4")
			w.sendEvent("ADDED", row("tail", "5", "5"))
			close(w.done)
			resumed := watch(a, "5")
			metrics(t, addr, controllerSamples{active: 2})
			// A locked dirty key with higher priority cannot occupy a second worker.
			peer.ok(row("peer", "4", "5"))
			tail := next(a, "tail", "5")
			busy.ok(row("busy", "1", "0"))
			follow := next(a, "busy", "3")
			metrics(t, addr, controllerSamples{active: 2, success: 2})
			resumed.sendEvent("ADDED", row("pending", "6", "50"))
			close(resumed.done)
			stopManager(a, syscall.SIGINT, watch(a, "6"), tail, follow)
		})
		t.Run(mode+"-rate-limited-retry", func(t *testing.T) {
			t.Parallel()
			a, addr := start(t, annotation)
			w := watch(a, "root")
			w.sendEvent("ADDED", row("retry", "1", "6"))
			first := next(a, "retry", "1")
			first.ResponseWriter.Header().Set("Retry-After", "30")
			begin := time.Now()
			first.reject(429)
			for range 5 {
				a.get("retry").reject(503)
			}
			live := a.get("retry")
			// 5+10+20+40+80+160 ms from the default priority queue limiter.
			checkDelay(t, begin, 270*time.Millisecond, 6*time.Second)
			live.ok(row("retry", "2", "6"))
			if snapshot {
				finish(a, "retry", "2")
			}
			metrics(t, addr, controllerSamples{errors: 6, retries: 6, success: 1})
			stopManager(a, syscall.SIGTERM, w)
		})
	}
	t.Run("snapshot-metadata-only-promotion", func(t *testing.T) {
		a, _, addr := observedManager(t, binary, manager+annotation, true)
		a.discover(group, groupDiscovery, people)
		a.page("").ok(personList("root"))
		w := a.watch("root")
		w.sendEvent("ADDED", row("hold", "1", "0"))
		held := a.patch("hold", "1", object{key: "hold1"})
		w.sendEvent("ADDED", row("medium", "2", "5"))
		w.sendEvent("ADDED", row("low", "3", "1"))
		// Only metadata changes. Boost an existing offer while respecting
		// the latest conditional-write revision and the unchanged payload.
		boosted := row("low", "4", "10")
		boosted["spec"] = object{"message": "low3"}
		w.sendEvent("MODIFIED", boosted)
		idle := row("idle", "5", "15")
		idle["metadata"].(object)["annotations"].(object)[key] = "idle5"
		w.sendEvent("ADDED", idle)
		close(w.done)
		resumed := a.watch("5")
		held.ok(row("hold", "1", "0"))
		a.patch("low", "4", object{key: "low3"}).ok(boosted)
		a.patch("medium", "2", object{key: "medium2"}).ok(row("medium", "2", "5"))
		managerMetrics(t, addr, 1, map[string]controllerSamples{"dev-sync": {ready: 1, success: 3, patches: 3}})
		stopManager(a, syscall.SIGTERM, resumed)
	})
	t.Run("requests-delay-preempted-once", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, requests+annotation+" --verify-after-ms=700")
		a.expect("GET", people, nil).ok(personList("root"))
		w := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
		w.sendEvent("ADDED", row("timer", "1", "10"))
		a.get("timer").ok(row("timer", "1", "10"))
		managerMetrics(t, addr, 1, map[string]controllerSamples{"requests": {ready: 1, success: 1}})
		w.sendEvent("ADDED", row("hold", "2", "2"))
		held := a.get("hold")
		w.sendEvent("ADDED", row("medium", "3", "5"))
		w.sendEvent("MODIFIED", row("timer", "4", "-1"))
		close(w.done)
		resumed := a.scopedWatches(map[string]watchScope{"4": {people, false}})["4"]
		held.reject(404)
		// The immediate offer inherits the timer's higher priority. The old
		// alarm must be consumed, unlike the independent FIFO delaying queue.
		a.get("timer").reject(404)
		a.get("medium").reject(404)
		resumed.sendEvent("ADDED", row("later", "5", "0"))
		marker := a.get("later")
		begin := time.Now()
		marker.ok(row("later", "5", "0"))
		last := a.get("later")
		checkDelay(t, begin, 650*time.Millisecond, 4*time.Second)
		last.reject(404)
		managerMetrics(t, addr, 1, map[string]controllerSamples{"requests": {ready: 1, success: 6}})
		stopManager(a, syscall.SIGTERM, resumed)
	})
	t.Run("manager-keyed-annotation", func(t *testing.T) {
		const flags = "--controller=reader,lab.example/v1,Person,dev,requests" + sharedFlags + annotation + " " + queue + "reader"
		a := startRuntime(t, binary, "manager", flags, false)
		a.discover(group, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("root"))
		w := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
		w.sendEvent("ADDED", row("hold", "1", "0"))
		held := a.get("hold")
		w.sendEvent("ADDED", row("low", "2", "1"))
		w.sendEvent("ADDED", row("high", "3", "2"))
		close(w.done)
		resumed := a.scopedWatches(map[string]watchScope{"3": {people, false}})["3"]
		held.reject(404)
		a.get("high").reject(404)
		a.get("low").reject(404)
		stopManager(a, syscall.SIGTERM, resumed)
	})
	for name, opts := range map[string]string{
		"one-shot":       devController + " --cache " + queue + "dev-sync",
		"uncached":       devController + " --watch " + queue + "dev-sync",
		"unshared":       devController + informerFlags + " " + queue + "dev-sync",
		"empty":          devController + sharedFlags + " " + queue,
		"unknown":        devController + sharedFlags + " " + queue + "missing",
		"duplicate":      manager + " " + queue + "dev-sync",
		"two-queues":     manager + " " + ownerController + " " + queue + "owners",
		"fifo":           manager + " --concurrent-queue=dev-sync",
		"different-fifo": manager + " " + ownerController + " --concurrent-queue=owners",
		"queue-driver":   manager + " --queue-driver=dev-sync,bounded-fifo,16",
		"bad-annotation": manager + " --priority-annotation=a/b/c",
		"dispatch":       manager + " --reconcile-qps=10 --reconcile-burst=2",
		"attempts":       manager + " --max-attempts=3",
		"retry-base":     manager + " --retry-base-ms=10",
		"retry-max":      manager + " --retry-max-ms=100",
		"retry-fast":     manager + " --retry-fast-attempts=2",
		"retry-budget":   manager + " --retry-qps=10 --retry-burst=2",
	} {
		t.Run("reject-manager-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", opts, false).finish(true) })
	}
	for name, opts := range map[string]string{
		"one-shot": requests, "bare": "--watch --concurrent-priority-queue",
		"empty": "--watch " + queue, "wrong": "--watch " + queue + "other",
		"duplicate":                "--watch " + requests + " " + requests,
		"fifo-first":               "--watch --concurrent-queue=requests " + requests,
		"fifo-last":                "--watch " + requests + " --concurrent-queue=requests",
		"annotation-without-queue": "--watch" + annotation,
		"bad-annotation":           "--watch " + requests + " --priority-annotation=BAD/key",
		"attempts":                 "--watch " + requests + " --max-attempts=3",
		"retry":                    "--watch " + requests + " --retry-base-ms=10",
		"dispatch":                 "--watch " + requests + " --reconcile-qps=10",
	} {
		t.Run("reject-requests-"+name, func(t *testing.T) {
			startRuntime(t, binary, "requests", personVersion+" Person dev "+opts, false).finish(true)
		})
	}
}
