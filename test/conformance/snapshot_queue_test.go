package conformance

import (
	"bytes"
	"net/http"
	"net/url"
	"syscall"
	"testing"
	"time"
)

// A concurrent queue sees namespaced keys. Only work still authorized by
// the current informer image can reach the object callback. A retry or
// scheduled verification reads the live object and rechecks its UID.
func TestSnapshotQueue(t *testing.T) {
	binary := clientBinary(t)
	const (
		flag      = " --concurrent-queue=dev-sync"
		manager   = devController + sharedFlags + flag
		discovery = "/apis/lab.example/v1"
	)
	row := func(name, rv, value string) object {
		p := personObject(name, rv, object{"message": value}, nil)
		p["metadata"].(object)["uid"] = "id-" + name
		return p
	}
	done := func(name, rv, value string) object {
		p := row(name, rv, value)
		p["metadata"].(object)["annotations"] = object{key: value}
		return p
	}
	start := func(t *testing.T, opts string) (*reconcileAPI, string, request) {
		t.Helper()
		a, _, addr := observedManager(t, binary, manager+opts, true)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("root"))
		w := a.watch("root")
		w.ResponseWriter.(http.Flusher).Flush()
		return a, addr, w
	}
	check := func(t *testing.T, addr string, want controllerSamples) {
		t.Helper()
		want.ready = 1
		managerMetrics(t, addr, 1, map[string]controllerSamples{"dev-sync": want})
		for line := range bytes.Lines(readRuntimeMetrics(addr).body) {
			if bytes.HasPrefix(line, []byte("workqueue_")) {
				t.Fatalf("unregistered queue sample: %s", line)
			}
		}
	}
	for _, mode := range []string{"initial", "added", "modified"} {
		t.Run("require-uid-"+mode, func(t *testing.T) {
			a := startRuntime(t, binary, "manager", manager, false)
			a.discover(discovery, groupDiscovery, people)
			bad := row("busy", "2", "unsafe")
			delete(bad["metadata"].(object), "uid")
			switch mode {
			case "initial":
				a.page("").ok(personList("root", bad))
				// The shared producer can start its watch while the controller
				// checks the initial image. No object request may be issued.
				select {
				case r := <-a.requests:
					if r.Method != "GET" || r.URL.Path != people {
						t.Fatalf("unexpected %s %s", r.Method, r.URL)
					}
					a.checkRequest(r, url.Values{"labelSelector": {label + "=true"}, "watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {"root"}})
				case <-a.exited:
				case <-time.After(4 * time.Second):
					t.Fatal("missing initial UID did not stop the controller")
				}
			case "added":
				a.page("").ok(personList("root"))
				a.watch("root").sendEvent("ADDED", bad)
			case "modified":
				a.page("").ok(personList("root", done("busy", "1", "old")))
				a.watch("root").sendEvent("MODIFIED", bad)
			}
			a.failed("concurrent snapshot requires a UID")
		})
	}
	t.Run("initial-pages-and-fifo", func(t *testing.T) {
		a, addr, _ := observedManager(t, binary, manager, true)
		a.discover(discovery, groupDiscovery, people)
		first := personList("root", row("busy", "1", "first"), done("quiet", "2", "ok"))
		first["metadata"].(object)["continue"] = "page+/="
		a.page("").ok(first)
		last := a.page("page+/=")
		checkProbe(t, addr, "GET", "/readyz", 503)
		last.ok(personList("root", row("queued", "3", "old")))
		held, w := a.receive("PATCH", "first key or watch"), a.receive("GET", "watch or first key")
		if held.URL.Path == people {
			held, w = w, held
		}
		if held.Method != "PATCH" || held.URL.Path != people+"/busy" || w.Method != "GET" || w.URL.Path != people {
			t.Fatalf("unexpected initial operations %s %s and %s %s", held.Method, held.URL, w.Method, w.URL)
		}
		a.checkRequest(held, nil)
		checkPatch(t, held.Request, object{"metadata": object{"resourceVersion": "1", "annotations": object{key: "first"}}})
		a.checkRequest(w, url.Values{"labelSelector": {label + "=true"}, "watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {"root"}})
		w.sendEvent("ADDED", row("live", "4", "next"))
		w.sendEvent("MODIFIED", row("queued", "5", "new"))
		w.sendEvent("MODIFIED", row("busy", "6", "second"))
		w.sendEvent("MODIFIED", row("busy", "7", "last"))
		close(w.done)
		next := a.watch("7")
		check(t, addr, controllerSamples{active: 1})
		held.ok(done("busy", "8", "first"))
		a.patch("queued", "5", object{key: "new"}).ok(done("queued", "9", "new"))
		a.patch("live", "4", object{key: "next"}).ok(done("live", "10", "next"))
		a.patch("busy", "7", object{key: "last"}).ok(done("busy", "11", "last"))
		check(t, addr, controllerSamples{success: 4, patches: 4})
		stopManager(a, syscall.SIGTERM, next)
	})
	t.Run("parallel-dirty-conflict-and-cancel", func(t *testing.T) {
		a, addr, w := start(t, " --workers=2")
		w.sendEvent("ADDED", row("busy", "1", "old"))
		held := a.patch("busy", "1", object{key: "old"})
		w.sendEvent("MODIFIED", row("busy", "2", "intermediate"))
		w.sendEvent("MODIFIED", row("busy", "3", "latest"))
		w.sendEvent("ADDED", row("peer", "4", "parallel"))
		peer := a.patch("peer", "4", object{key: "parallel"})
		check(t, addr, controllerSamples{active: 2})
		held.reject(409)
		follow := a.patch("busy", "3", object{key: "latest"})
		check(t, addr, controllerSamples{active: 2, errors: 1})
		w.sendEvent("ADDED", row("pending", "5", "never"))
		close(w.done)
		next := a.watch("5")
		stopManager(a, syscall.SIGINT, next, peer, follow)
	})
	t.Run("busy-replaced", func(t *testing.T) {
		a, addr, w := start(t, " --workers=2")
		w.sendEvent("ADDED", row("busy", "1", "old"))
		held := a.patch("busy", "1", object{key: "old"})
		replacement := row("busy", "2", "new")
		replacement["metadata"].(object)["uid"] = "new-uid"
		w.sendEvent("MODIFIED", replacement)
		w.sendEvent("ADDED", row("peer", "3", "ready"))
		peer := a.patch("peer", "3", object{key: "ready"})
		held.reject(503)
		a.patch("busy", "2", object{key: "new"}).ok(replacement)
		peer.ok(done("peer", "5", "ready"))
		check(t, addr, controllerSamples{errors: 1, success: 2, patches: 2})
		stopManager(a, syscall.SIGTERM, w)
	})
	for _, reason := range []string{"delete", "opt-out", "terminating", "replaced-converged"} {
		t.Run("obsolete-"+reason, func(t *testing.T) {
			a, addr, w := start(t, " --workers=2")
			w.sendEvent("ADDED", row("busy", "1", "old"))
			held := a.patch("busy", "1", object{key: "old"})
			event := "MODIFIED"
			p := row("busy", "2", "ignored")
			meta := p["metadata"].(object)
			switch reason {
			case "delete":
				event = "DELETED"
			case "opt-out":
				meta["labels"] = object{label: "false"}
			case "terminating":
				meta["deletionTimestamp"] = "2025-01-01T00:00:00Z"
			case "replaced-converged":
				meta["uid"] = "new-uid"
				meta["annotations"] = object{key: "ignored"}
			}
			w.sendEvent(event, p)
			w.sendEvent("ADDED", row("peer", "3", "fast"))
			peer := a.patch("peer", "3", object{key: "fast"})
			held.reject(409)
			check(t, addr, controllerSamples{active: 1, errors: 1})
			w.sendEvent("ADDED", row("barrier", "4", "ready"))
			a.patch("barrier", "4", object{key: "ready"}).ok(done("barrier", "5", "ready"))
			check(t, addr, controllerSamples{active: 1, errors: 1, success: 1, patches: 1})
			stopManager(a, syscall.SIGTERM, w, peer)
		})
	}
	t.Run("queued-relist", func(t *testing.T) {
		a, addr, w := start(t, "")
		busy := row("busy", "1", "held")
		w.sendEvent("ADDED", busy)
		held := a.patch("busy", "1", object{key: "held"})
		w.sendEvent("ADDED", row("gone", "2", "stale"))
		w.sendEvent("ADDED", row("updated", "3", "stale"))
		w.sendEvent("ERROR", exchange{}.reject(410).response)
		close(w.done)
		a.page("").ok(personList("fresh", busy, row("updated", "4", "latest"), row("new", "5", "extra")))
		next := a.watch("fresh")
		held.ok(done("busy", "6", "held"))
		a.patch("updated", "4", object{key: "latest"}).ok(done("updated", "7", "latest"))
		a.patch("new", "5", object{key: "extra"}).ok(done("new", "8", "extra"))
		check(t, addr, controllerSamples{success: 3, patches: 3})
		stopManager(a, syscall.SIGTERM, next)
	})
	t.Run("retry-live-same-uid", func(t *testing.T) {
		a, addr, w := start(t, "")
		w.sendEvent("ADDED", row("busy", "1", "old"))
		held := a.patch("busy", "1", object{key: "old"})
		held.ResponseWriter.Header().Set("Retry-After", "30")
		begin := time.Now()
		held.reject(429)
		for range 5 {
			a.get("busy").reject(503)
		}
		live := a.get("busy")
		checkDelay(t, begin, 270*time.Millisecond, 6*time.Second)
		live.ok(row("busy", "2", "fresh"))
		a.patch("busy", "2", object{key: "fresh"}).ok(done("busy", "3", "fresh"))
		check(t, addr, controllerSamples{errors: 6, retries: 6, success: 1, patches: 1})
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("retry-live-different-uid", func(t *testing.T) {
		a, addr, w := start(t, "")
		w.sendEvent("ADDED", row("busy", "1", "old"))
		a.patch("busy", "1", object{key: "old"}).reject(409)
		fresh := row("busy", "2", "new")
		fresh["metadata"].(object)["uid"] = "new-uid"
		a.get("busy").ok(fresh)
		check(t, addr, controllerSamples{errors: 1, retries: 1, success: 1})
		w.sendEvent("MODIFIED", fresh)
		a.patch("busy", "2", object{key: "new"}).ok(fresh)
		check(t, addr, controllerSamples{errors: 1, retries: 1, success: 2, patches: 1})
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("verification-skips-retired-keys", func(t *testing.T) {
		a, addr, w := start(t, " --verify-after-ms=450")
		for _, name := range []string{"gone", "replaced", "peer"} {
			w.sendEvent("ADDED", row(name, "1", name))
			a.patch(name, "1", object{key: name}).ok(done(name, "2", name))
			switch name {
			case "gone":
				w.sendEvent("DELETED", done(name, "3", name))
			case "replaced":
				p := done(name, "3", name)
				p["metadata"].(object)["uid"] = "new-uid"
				w.sendEvent("MODIFIED", p)
			}
		}
		// The peer timer was scheduled last. It establishes both older
		// timers have elapsed without any live reads of retired identities.
		a.get("peer").ok(done("peer", "4", "peer"))
		check(t, addr, controllerSamples{success: 4, patches: 3})
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("new-verification-has-its-own-deadline", func(t *testing.T) {
		t.Parallel()
		a, addr, w := start(t, " --verify-after-ms=800")
		w.sendEvent("ADDED", row("busy", "1", "first"))
		a.patch("busy", "1", object{key: "first"}).ok(done("busy", "2", "first"))
		check(t, addr, controllerSamples{success: 1, patches: 1})
		w.sendEvent("MODIFIED", row("busy", "3", "second"))
		second := a.patch("busy", "3", object{key: "second"})
		// Separate the two deadlines enough to detect an earlier queue timer
		// consuming the replacement's permission to read the live object.
		select {
		case r := <-a.requests:
			t.Fatalf("unexpected request before second completion: %s", r.URL)
		case <-time.After(180 * time.Millisecond):
		}
		begin := time.Now()
		second.ok(done("busy", "4", "second"))
		live := a.get("busy")
		checkDelay(t, begin, 750*time.Millisecond, 3*time.Second)
		live.ok(done("busy", "4", "second"))
		check(t, addr, controllerSamples{success: 3, patches: 2})
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("timeout-then-retry", func(t *testing.T) {
		t.Parallel()
		a, addr, w := start(t, " --reconcile-timeout-ms=350")
		w.sendEvent("ADDED", row("busy", "1", "old"))
		held := a.patch("busy", "1", object{key: "old"})
		disconnected(t, held)
		a.get("busy").ok(done("busy", "2", "fixed"))
		check(t, addr, controllerSamples{errors: 1, retries: 1, success: 1})
		readRuntimeMetrics(addr).parse(t, map[string]runtimeCounts{"dev-sync": {workers: 1, failures: 1, timeouts: 1, success: 1}}, true)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("filtered-update-changes-pending-image", func(t *testing.T) {
		a, addr, w := start(t, " --event-filter=dev-sync,labels")
		w.sendEvent("ADDED", row("busy", "1", "first"))
		held := a.patch("busy", "1", object{key: "first"})
		w.sendEvent("ADDED", row("pending", "2", "stale"))
		w.sendEvent("MODIFIED", row("pending", "3", "latest"))
		close(w.done)
		next := a.watch("3")
		held.ok(done("busy", "4", "first"))
		a.patch("pending", "3", object{key: "latest"}).ok(done("pending", "5", "latest"))
		check(t, addr, controllerSamples{success: 2, patches: 2})
		stopManager(a, syscall.SIGTERM, next)
	})
	t.Run("shared-feed-independent-drivers", func(t *testing.T) {
		a, _, addr := observedManager(t, binary, manager+" "+ownerController+" --queue-driver=owners,bounded-fifo,16", true)
		for range 2 {
			a.discover(discovery, groupDiscovery, people)
		}
		a.page("").ok(personList("root"))
		w := a.watch("root")
		message := row("one", "1", "first")
		w.sendEvent("ADDED", message)
		first := a.patch("one", "1", object{key: "first"})
		owner := done("two", "2", "already")
		owner["spec"].(object)["owner"] = "team"
		w.sendEvent("ADDED", owner)
		second := a.patch("two", "2", object{ownerKey: "team"})
		queueMetrics(t, addr, map[string]queueProgress{"owners": {adds: 1, taken: 1}})
		first.ok(done("one", "3", "first"))
		second.ok(owner)
		completed := controllerSamples{ready: 1, success: 1, patches: 1}
		managerMetrics(t, addr, 1, map[string]controllerSamples{"owners": completed, "dev-sync": completed})
		queueMetrics(t, addr, map[string]queueProgress{"owners": {adds: 1, taken: 1, done: 1}})
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("resync-cached-repair", func(t *testing.T) {
		t.Parallel()
		a, _, w := start(t, " --sync-period-ms=500")
		p := row("current", "1", "desired")
		w.sendEvent("ADDED", p)
		a.patch("current", "1", object{key: "desired"}).ok(done("current", "2", "desired"))
		// The PATCH reply is not a cache event. Without another observation
		// a local sweep must use the exact same cached version and message.
		second := a.patch("current", "1", object{key: "desired"})
		off := row("current", "3", "ignored")
		delete(off["metadata"].(object), "labels")
		w.sendEvent("MODIFIED", off)
		close(w.done)
		next := a.watch("3")
		second.ok(done("current", "4", "desired"))
		quietResync(t, a, 800*time.Millisecond)
		stopManager(a, syscall.SIGTERM, next)
	})
	t.Run("resync-predicate", func(t *testing.T) {
		t.Parallel()
		a, _, w := start(t, " --sync-period-ms=100 --event-filter=dev-sync,labels")
		first := row("current", "1", "old")
		w.sendEvent("ADDED", first)
		a.patch("current", "1", object{key: "old"}).ok(done("current", "2", "old"))
		w.sendEvent("MODIFIED", row("current", "3", "new"))
		quietResync(t, a, 300*time.Millisecond)
		fresh := row("current", "4", "new")
		fresh["metadata"].(object)["labels"].(object)["changed"] = "yes"
		w.sendEvent("MODIFIED", fresh)
		stopManager(a, syscall.SIGTERM, w, a.patch("current", "4", object{key: "new"}))
	})
	t.Run("resync-halts-during-relist", func(t *testing.T) {
		t.Parallel()
		a, _, w := start(t, " --sync-period-ms=250")
		w.sendEvent("ADDED", row("gone", "1", "old"))
		a.patch("gone", "1", object{key: "old"}).ok(done("gone", "2", "old"))
		w.sendEvent("ERROR", exchange{}.reject(410).response)
		close(w.done)
		page := a.page("")
		quietResync(t, a, 550*time.Millisecond)
		page.ok(personList("fresh"))
		next := a.watch("fresh")
		quietResync(t, a, 350*time.Millisecond)
		next.sendEvent("ADDED", row("live", "5", "new"))
		stopManager(a, syscall.SIGTERM, next, a.patch("live", "5", object{key: "new"}))
	})
	t.Run("resync-retires-verify", func(t *testing.T) {
		t.Parallel()
		a, addr, w := start(t, " --sync-period-ms=175 --verify-after-ms=650")
		w.sendEvent("ADDED", row("good", "1", "desired"))
		a.patch("good", "1", object{key: "desired"}).ok(done("good", "2", "desired"))
		w.sendEvent("MODIFIED", done("good", "2", "desired"))
		// A converged image still reconciles locally. Its first resync
		// supersedes the older verification so a stale alarm cannot GET.
		quietResync(t, a, 950*time.Millisecond)
		seen := scrapeManager(t, addr)
		if n := seen[sampleKey{"mirror_reconcile_total", "dev-sync", "success"}]; n < 4 {
			t.Fatalf("expected repeated no-op attempts on the cached image, got %v", n)
		}
		if n := seen[sampleKey{"mirror_patches_total", "dev-sync", ""}]; n != 1 {
			t.Fatalf("expected one repair, got %v", n)
		}
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("resync-dirties-busy-key", func(t *testing.T) {
		t.Parallel()
		a, _, w := start(t, " --sync-period-ms=250 --workers=2")
		w.sendEvent("ADDED", row("busy", "1", "held"))
		held := a.patch("busy", "1", object{key: "held"})
		w.sendEvent("ADDED", row("peer", "2", "ready"))
		for range 2 {
			a.patch("peer", "2", object{key: "ready"}).ok(done("peer", "3", "ready"))
		}
		last := a.patch("peer", "2", object{key: "ready"})
		// Waiting ticks coalesce into cached work instead of a live retry.
		held.reject(409)
		follow := a.patch("busy", "1", object{key: "held"})
		stopManager(a, syscall.SIGTERM, w, last, follow)
	})
	t.Run("fatal-permission", func(t *testing.T) {
		a, _, w := start(t, "")
		w.sendEvent("ADDED", row("denied", "1", "never"))
		a.patch("denied", "1", object{key: "never"}).reject(403)
		a.failed("dev-sync", "403")
		disconnected(t, w)
	})
	t.Run("isolated-error", func(t *testing.T) {
		a, addr, w := start(t, " --isolate-errors")
		w.sendEvent("ADDED", row("denied", "1", "never"))
		a.patch("denied", "1", object{key: "never"}).reject(403)
		w.sendEvent("ADDED", row("peer", "2", "ok"))
		a.patch("peer", "2", object{key: "ok"}).ok(done("peer", "3", "ok"))
		check(t, addr, controllerSamples{success: 1, errors: 1, patches: 1})
		stopManager(a, syscall.SIGTERM, w)
	})
	for name, opts := range map[string]string{
		"one-shot": devController + " --cache" + flag, "uncached": devController + " --watch" + flag, "unshared": devController + informerFlags + flag,
		"empty": devController + sharedFlags + " --concurrent-queue=", "unknown": devController + sharedFlags + " --concurrent-queue=missing",
		"duplicate": manager + flag, "two-queues": manager + " " + ownerController + " --concurrent-queue=owners",
		"queue-driver": manager + " --queue-driver=dev-sync,bounded-fifo,16",
		"priority":     manager + " --priority-annotation=urgency", "dispatch": manager + " --reconcile-qps=10 --reconcile-burst=2",
		"attempts": manager + " --max-attempts=3", "retry-base": manager + " --retry-base-ms=10", "retry-max": manager + " --retry-max-ms=100",
		"retry-fast": manager + " --retry-fast-attempts=2", "retry-budget": manager + " --retry-qps=10 --retry-burst=2",
		"resync-zero":      manager + " --sync-period-ms=0",
		"resync-negative":  manager + " --sync-period-ms=-1",
		"resync-duplicate": manager + " --sync-period-ms=500 --sync-period-ms=500",
	} {
		t.Run("reject-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", opts, false).finish(true) })
	}
}
