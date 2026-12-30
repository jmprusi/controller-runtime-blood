package conformance

import (
	"io"
	"net/url"
	"syscall"
	"testing"
	"time"
)

// A dynamic confirmation starts no ConfigMap feed until a valid Greeting
// actually asks for its child. A worker then reads the live root and child.
// Subsequent confirmation must use the dynamic snapshot, never a hidden GET.
func TestReadYourWritesDynamic(t *testing.T) {
	binary := clientBinary(t)
	const (
		confirm   = " --confirm-child=dynamic-"
		barrier   = " --read-your-writes"
		discovery = "/apis/lab.example/v1"
		core      = "/api/v1"
	)
	root := greeting("kai", "5", "hello", greetingFinalizer)
	child := func(rv string) object { return greetingConfig(root, rv, "hello") }
	start := func(t *testing.T, opts string) childConfirmation {
		t.Helper()
		a := startRuntime(t, binary, "operator", "dev --watch"+opts, false)
		a.discover(discovery, greetingDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("4"))
		w := a.scopedWatches(map[string]watchScope{"4": {greetings, false}})["4"]
		return childConfirmation{reconcileAPI: a, roots: w}
	}
	load := func(t *testing.T, opts string, items ...object) (childConfirmation, request) {
		t.Helper()
		c := start(t, opts)
		c.roots.sendEvent("ADDED", root)
		c.discover(core, coreDiscovery, greetings)
		c.expect("GET", configsPath, nil).ok(snapshot("8", items...).response)
		c.children = dynamicSyncedAt(c.reconcileAPI, greetings+"/kai", configsPath, "8", root)
		c.discover(core, coreDiscovery, greetings)
		return c, c.expect("GET", configsPath+"/kai", nil)
	}
	update := func(c childConfirmation, read request) request {
		c.t.Helper()
		read.ok(greetingConfig(root, "9", "drift"))
		return operatorMutation(c.reconcileAPI, "PATCH", configsPath+"/kai", object{
			"metadata": object{"resourceVersion": "9"}, "data": object{"message": "hello"},
		})
	}
	create := func(c childConfirmation, read request) request {
		c.t.Helper()
		read.reject(404)
		return operatorMutation(c.reconcileAPI, "POST", configsPath, greetingConfig(root, "", "hello"))
	}
	for _, mode := range []string{"get", "list"} {
		opts := confirm + mode + barrier
		t.Run(mode+"-delayed-create", func(t *testing.T) {
			t.Parallel()
			c, read := load(t, opts)
			create(c, read).reply(exchange{status: 201, response: child("10")})
			c.quiet(240 * time.Millisecond)
			c.children.sendEvent("ADDED", child("10"))
			c.stop(c.ready("kai"))
		})
		t.Run(mode+"-stale-matching-data", func(t *testing.T) {
			t.Parallel()
			c, read := load(t, opts, child("8"))
			update(c, read).ok(child("10"))
			c.children.sendEvent("ADDED", indexedConfig("other", "9"))
			c.children.sendEvent("BOOKMARK", object{"apiVersion": "v1", "kind": "ConfigMap", "metadata": object{"resourceVersion": "11"}})
			c.quiet(200 * time.Millisecond)
			c.children.sendEvent("ADDED", indexedConfig("progress", "12"))
			c.stop(c.ready("kai"))
		})
		t.Run(mode+"-without-barrier", func(t *testing.T) {
			c, read := load(t, confirm+mode, child("8"))
			update(c, read).ok(child("10"))
			c.stop(c.ready("kai"))
		})
		t.Run(mode+"-observation-before-write-response", func(t *testing.T) {
			c, read := load(t, opts)
			pending := create(c, read)
			c.children.sendEvent("ADDED", child("10"))
			close(c.children.done)
			c.children = c.scopedWatches(map[string]watchScope{"10": {configsPath, false}})["10"]
			pending.reply(exchange{status: 201, response: child("10")})
			c.stop(c.ready("kai"))
		})
		t.Run(mode+"-cancel", func(t *testing.T) {
			t.Parallel()
			c, read := load(t, opts, child("8"))
			update(c, read).ok(child("10"))
			c.quiet(220 * time.Millisecond)
			c.stop()
		})
	}
	// A second worker may have its own empty discovery cache, but it
	// must never fetch a new snapshot for a feed already in use.
	workerRead := func(a *reconcileAPI, path string) request {
		a.t.Helper()
		r := a.receive("GET", path)
		a.checkRequest(r, nil)
		if r.Method == "GET" && r.URL.Path == core {
			io.WriteString(r.ResponseWriter, coreDiscovery)
			close(r.done)
			return a.expect("GET", path, nil)
		}
		if r.Method != "GET" || r.URL.Path != path {
			a.t.Fatalf("unexpected %s %s, expected GET %s", r.Method, r.URL, path)
		}
		return r
	}
	for _, mode := range []string{"get", "list"} {
		t.Run(mode+"-inflight-peer", func(t *testing.T) {
			t.Parallel()
			peer := greeting("peer", "5", "hello", greetingFinalizer)
			other := greetingConfig(peer, "7", "hello")
			c, read := load(t, confirm+mode+barrier+" --workers=2 --retry-base-ms=5000", child("8"), other)
			pending := update(c, read)
			c.roots.sendEvent("ADDED", peer)
			workerRead(c.reconcileAPI, configsPath+"/peer").ok(other)
			// Only the collection read waits for another writer on this feed.
			// A rejected write has no observation to wait for.
			if mode == "list" {
				c.quiet(180 * time.Millisecond)
				pending.reject(409)
				c.stop(c.ready("peer"))
			} else {
				c.stop(c.ready("peer"), pending)
			}
		})
	}
	t.Run("retire-one-namespace", func(t *testing.T) {
		t.Parallel()
		const prodRoots = "/apis/lab.example/v1/namespaces/prod/greetings"
		const prodChildren = "/api/v1/namespaces/prod/configmaps"
		peer := inNamespace("prod", greeting("kai", "5", "hello", greetingFinalizer))
		peer["metadata"].(object)["uid"] = "prod-root"
		other := inNamespace("prod", greetingConfig(peer, "7", "hello"))
		other["metadata"].(object)["uid"] = "prod-child"
		a := startRuntime(t, binary, "operator", "dev+prod --watch --workers=2"+confirm+"list"+barrier, false)
		a.discover(discovery, greetingDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("4"))
		a.expect("GET", prodRoots, nil).ok(greetingList("3"))
		s := a.scopedWatches(map[string]watchScope{"4": {greetings, false}, "3": {prodRoots, false}})
		s["4"].sendEvent("ADDED", root)
		a.discover(core, coreDiscovery, greetings)
		a.expect("GET", configsPath, nil).ok(snapshot("8", child("8")).response)
		devFeed := dynamicSyncedAt(a, greetings+"/kai", configsPath, "8", root)
		c := childConfirmation{a, s["4"], devFeed}
		a.discover(core, coreDiscovery, greetings)
		update(c, a.expect("GET", configsPath+"/kai", nil)).ok(child("10000"))
		// A second namespace starts its own feed. Its List must not be
		// blocked by an acknowledged write with the same name elsewhere.
		s["3"].sendEvent("ADDED", peer)
		a.discover(core, coreDiscovery, greetings)
		a.expect("GET", prodChildren, nil).ok(snapshot("7", other).response)
		prodFeed := dynamicSyncedAt(a, prodRoots+"/kai", prodChildren, "7", peer)
		workerRead(a, prodChildren+"/kai").ok(other)
		prodReady := operatorMutation(a, "PATCH", prodRoots+"/kai/status", object{
			"metadata": object{"resourceVersion": "5"}, "status": greetingStatus(3, "Reconciled"),
		})
		prodFeed.sendEvent("ADDED", inNamespace("prod", indexedConfig("unrelated", "10001")))
		c.quiet(150 * time.Millisecond)
		// Retiring dev must abort the pending confirmation without publishing
		// stale status, and leave the prod watch live at its own cursor.
		s["4"].sendEvent("DELETED", greeting("kai", "6", "hello", greetingFinalizer))
		disconnected(t, devFeed)
		c.quiet(150 * time.Millisecond)
		prodFeed.sendEvent("ADDED", inNamespace("prod", indexedConfig("another", "10002")))
		close(prodFeed.done)
		next := a.scopedWatches(map[string]watchScope{"10002": {prodChildren, false}})["10002"]
		stopManager(a, syscall.SIGTERM, s["4"], s["3"], next, prodReady)
	})
	t.Run("retire-and-replace", func(t *testing.T) {
		t.Parallel()
		c, read := load(t, confirm+"get"+barrier, child("8"))
		update(c, read).ok(child("10000"))
		c.quiet(175 * time.Millisecond)
		c.roots.sendEvent("DELETED", greeting("kai", "6", "hello", greetingFinalizer))
		disconnected(t, c.children)
		c.quiet(170 * time.Millisecond)
		// Reusing a resource name must not carry a previous dynamic store's
		// watermark or outstanding writes into a new incarnation's cache.
		replacement := greeting("kai", "7", "hello", greetingFinalizer)
		replacement["metadata"].(object)["uid"] = "replacement"
		fresh := greetingConfig(replacement, "11", "hello")
		fresh["metadata"].(object)["uid"] = "new-child"
		c.roots.sendEvent("ADDED", replacement)
		c.discover(core, coreDiscovery, greetings)
		c.expect("GET", configsPath, nil).ok(snapshot("12", fresh).response)
		c.children = dynamicSyncedAt(c.reconcileAPI, greetings+"/kai", configsPath, "12", replacement)
		c.expect("GET", configsPath+"/kai", nil).ok(fresh)
		status := operatorMutation(c.reconcileAPI, "PATCH", greetings+"/kai/status", object{
			"metadata": object{"resourceVersion": "7"}, "status": greetingStatus(3, "Reconciled"),
		})
		c.stop(status)
	})
	t.Run("lazy-invalid-spec", func(t *testing.T) {
		c := start(t, confirm+"list"+barrier)
		c.roots.sendEvent("ADDED", greeting("kai", "5", nil))
		rejected := operatorMutation(c.reconcileAPI, "PATCH", greetings+"/kai/status", object{
			"metadata": object{"resourceVersion": "5"}, "status": greetingStatus(3, "InvalidSpec"),
		})
		stopManager(c.reconcileAPI, syscall.SIGTERM, c.roots, rejected)
	})
	t.Run("failed-write", func(t *testing.T) {
		c, read := load(t, confirm+"list"+barrier+" --retry-base-ms=20", child("8"))
		update(c, read).reject(409)
		c.get("kai").ok(root)
		c.expect("GET", configsPath+"/kai", nil).ok(child("8"))
		c.stop(c.ready("kai"))
	})
	t.Run("relist-after-expiry", func(t *testing.T) {
		t.Parallel()
		c, read := load(t, confirm+"list"+barrier, child("8"))
		update(c, read).ok(child("10"))
		c.children.sendEvent("ERROR", exchange{}.reject(410).response)
		close(c.children.done)
		first := snapshot("12", child("8")).response
		first["metadata"].(object)["continue"] = "last"
		c.expect("GET", configsPath, nil).ok(first)
		last := c.expect("GET", configsPath, url.Values{"continue": {"last"}})
		c.quiet(200 * time.Millisecond)
		last.ok(snapshot("12").response)
		stream, status := c.receive("GET", "watch or status"), c.receive("PATCH", "watch or status")
		if stream.Method == "PATCH" {
			stream, status = status, stream
		}
		if stream.Method != "GET" || stream.URL.Path != configsPath || status.Method != "PATCH" || status.URL.Path != greetings+"/kai/status" {
			t.Fatalf("unexpected %s %s and %s %s", stream.Method, stream.URL, status.Method, status.URL)
		}
		c.checkRequest(stream, url.Values{"resourceVersion": {"12"}, "watch": {"true"}, "allowWatchBookmarks": {"true"}})
		c.checkRequest(status, nil)
		checkPatch(t, status.Request, object{"metadata": object{"resourceVersion": "5"}, "status": object{"observedGeneration": float64(3), "ready": true, "reason": "Reconciled"}})
		c.children = stream
		c.stop(status)
	})
	for name, options := range map[string]string{
		"one-shot": confirm + "get", "list-one-shot": confirm + "list",
		"unknown": " --watch" + confirm + "all", "duplicate": " --watch" + confirm + "get" + confirm + "get",
		"mixed": " --watch" + confirm + "list --confirm-child=get",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "operator", "dev"+options, false).finish(true) })
	}
}
