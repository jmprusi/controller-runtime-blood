package conformance

import (
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Hold a worker in the cache check after EnsureControlled. Live reads are
// still observable on the API server, so a hidden GET or LIST fails the test.
type childConfirmation struct {
	*reconcileAPI
	roots, children request
}

func (c childConfirmation) begin(p object, indexed bool) request {
	c.t.Helper()
	name := p["metadata"].(object)["name"].(string)
	c.roots.sendEvent("ADDED", p)
	if indexed {
		// A preexisting child already maps to this newly eligible parent.
		c.get(name).ok(p)
	}
	return c.expect("GET", configsPath+"/"+name, nil)
}

func (c childConfirmation) repair(p object) request {
	c.t.Helper()
	c.begin(p, true).ok(greetingConfig(p, "9", "drift"))
	return operatorMutation(c.reconcileAPI, "PATCH", configsPath+"/kai", object{
		"metadata": object{"resourceVersion": "9"}, "data": object{"message": "hello"},
	})
}

func (c childConfirmation) create(p object) request {
	c.t.Helper()
	c.begin(p, false).reject(404)
	return operatorMutation(c.reconcileAPI, "POST", configsPath, greetingConfig(p, "", "hello"))
}

func (c childConfirmation) ready(name string) request {
	c.t.Helper()
	return operatorMutation(c.reconcileAPI, "PATCH", greetings+"/"+name+"/status", object{
		"metadata": object{"resourceVersion": "5"}, "status": greetingStatus(3, "Reconciled"),
	})
}

func (c childConfirmation) quiet(d time.Duration) {
	c.t.Helper()
	select {
	case r := <-c.requests:
		c.t.Fatalf("unexpected %s %s while waiting for cache confirmation", r.Method, r.URL)
	case <-c.exited:
		c.t.Fatalf("operator quit during confirmation: %s", c.output)
	case <-time.After(d):
	}
}

func (c childConfirmation) stop(held ...request) {
	c.t.Helper()
	stopManager(c.reconcileAPI, syscall.SIGTERM, append(held, c.roots, c.children)...)
}

func TestReadYourWrites(t *testing.T) {
	binary := clientBinary(t)
	const (
		enabled   = "--read-your-writes"
		check     = "--confirm-child="
		discovery = "/apis/lab.example/v1"
	)
	start := func(t *testing.T, opts string, children ...object) childConfirmation {
		t.Helper()
		a := startRuntime(t, binary, "operator", "dev --watch "+opts, false)
		a.discover(discovery, greetingDiscovery, greetings)
		a.discover("/api/v1", coreDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("4"))
		a.expect("GET", configsPath, nil).ok(snapshot("8", children...).response)
		streams := a.scopedWatches(map[string]watchScope{"4": {greetings, false}, "8": {configsPath, false}})
		return childConfirmation{a, streams["4"], streams["8"]}
	}
	root := greeting("kai", "5", "hello", greetingFinalizer)
	matching := func(rv string) object { return greetingConfig(root, rv, "hello") }
	for name, flags := range map[string]string{
		"default": "", "no-confirmation": enabled, "no-barrier": check + "get",
	} {
		t.Run(name, func(t *testing.T) {
			// The cache already has the desired payload, but predates a live
			// drift and repair. Neither option by itself forces this read to wait.
			c := start(t, flags, matching("8"))
			c.repair(root).ok(matching("10"))
			c.stop(c.ready("kai"))
		})
	}
	for _, mode := range []string{"get", "list"} {
		opts := enabled + " " + check + mode
		t.Run(mode+"-delayed-create", func(t *testing.T) {
			t.Parallel()
			c := start(t, opts)
			c.create(root).reply(exchange{status: 201, response: matching("10")})
			c.quiet(240 * time.Millisecond)
			c.children.sendEvent("ADDED", matching("10"))
			c.stop(c.ready("kai"))
		})
		t.Run(mode+"-early-watch", func(t *testing.T) {
			c := start(t, opts)
			write := c.create(root)
			c.children.sendEvent("ADDED", matching("10"))
			// Resume on the child's observation before acknowledging POST.
			close(c.children.done)
			c.children = c.scopedWatches(map[string]watchScope{"10": {configsPath, false}})["10"]
			write.reply(exchange{status: 201, response: matching("10")})
			c.stop(c.ready("kai"))
		})
		t.Run(mode+"-unrelated-key", func(t *testing.T) {
			t.Parallel()
			peer := greeting("peer", "5", "hello", greetingFinalizer)
			other := greetingConfig(peer, "7", "hello")
			c := start(t, opts+" --workers=2", matching("8"), other)
			write := c.repair(root)
			c.begin(peer, true).ok(other)
			var held []request
			if mode == "get" {
				// A named GET for peer has no dependency on kai's write.
				held = append(held, c.ready("peer"))
			} else {
				// The in-progress write belongs to this LIST, even before
				// the server tells us which RV will satisfy its barrier.
				c.quiet(140 * time.Millisecond)
			}
			write.ok(matching("10"))
			c.quiet(240 * time.Millisecond)
			// Progress on this physical feed includes unrelated objects.
			// Both cached children already carry the desired payload.
			c.children.sendEvent("ADDED", indexedConfig("unrelated", "11"))
			if mode == "get" {
				held = append(held, c.ready("kai"))
			} else {
				remaining := map[string]bool{greetings + "/kai/status": true, greetings + "/peer/status": true}
				for range 2 {
					status := c.receive("PATCH", "ready status")
					if status.Method != "PATCH" || !remaining[status.URL.Path] {
						t.Fatalf("unexpected %s %s", status.Method, status.URL)
					}
					c.checkRequest(status, nil)
					checkPatch(t, status.Request, object{"metadata": object{"resourceVersion": "5"}, "status": object{"observedGeneration": float64(3), "ready": true, "reason": "Reconciled"}})
					delete(remaining, status.URL.Path)
					held = append(held, status)
				}
			}
			c.stop(held...)
		})
		t.Run(mode+"-confirm-only-missing", func(t *testing.T) {
			t.Parallel()
			c := start(t, check+mode)
			create := c.create(root)
			before := time.Now()
			create.reply(exchange{status: 201, response: matching("10")})
			retry := c.get("kai")
			checkDelay(t, before, 80*time.Millisecond, 2*time.Second)
			c.children.sendEvent("ADDED", matching("10"))
			close(c.children.done)
			c.children = c.scopedWatches(map[string]watchScope{"10": {configsPath, false}})["10"]
			retry.ok(root)
			c.expect("GET", configsPath+"/kai", nil).ok(matching("10"))
			c.stop(c.ready("kai"))
		})
	}
	t.Run("list-per-physical-namespace", func(t *testing.T) {
		t.Parallel()
		const prodRoots = "/apis/lab.example/v1/namespaces/prod/greetings"
		const prodChildren = "/api/v1/namespaces/prod/configmaps"
		peer := inNamespace("prod", greeting("kai", "5", "hello", greetingFinalizer))
		other := inNamespace("prod", greetingConfig(peer, "7", "hello"))
		a := startRuntime(t, binary, "operator", "dev+prod --watch --workers=2 "+enabled+" "+check+"list", false)
		a.discover(discovery, greetingDiscovery, greetings)
		a.discover("/api/v1", coreDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("4"))
		a.expect("GET", prodRoots, nil).ok(greetingList("3"))
		a.expect("GET", configsPath, nil).ok(snapshot("8", matching("8")).response)
		a.expect("GET", prodChildren, nil).ok(snapshot("7", other).response)
		s := a.scopedWatches(map[string]watchScope{
			"4": {greetings, false}, "3": {prodRoots, false},
			"8": {configsPath, false}, "7": {prodChildren, false},
		})
		c := childConfirmation{a, s["4"], s["8"]}
		write := c.repair(root)
		// The List in prod ignores an outstanding write to dev/kai.
		s["3"].sendEvent("ADDED", peer)
		a.expect("GET", prodRoots+"/kai", nil).ok(peer)
		a.expect("GET", prodChildren+"/kai", nil).ok(other)
		prodReady := operatorMutation(a, "PATCH", prodRoots+"/kai/status", object{
			"metadata": object{"resourceVersion": "5"}, "status": greetingStatus(3, "Reconciled"),
		})
		write.ok(matching("10"))
		// Advancing prod cannot unblock the List in dev.
		s["7"].sendEvent("ADDED", inNamespace("prod", indexedConfig("progress", "11")))
		c.quiet(180 * time.Millisecond)
		c.children.sendEvent("ADDED", indexedConfig("progress", "12"))
		c.stop(c.ready("kai"), prodReady, s["3"], s["7"])
	})
	t.Run("stale-tombstone", func(t *testing.T) {
		t.Parallel()
		c := start(t, enabled+" "+check+"get", matching("8"))
		c.repair(root).ok(matching("10"))
		// An ignored deletion for a previous incarnation should neither
		// remove our matching cached child nor advance the write barrier.
		stale := matching("11")
		stale["metadata"].(object)["uid"] = "previous-incarnation"
		c.children.sendEvent("DELETED", stale)
		c.quiet(200 * time.Millisecond)
		c.children.sendEvent("ADDED", indexedConfig("progress", "12"))
		c.stop(c.ready("kai"))
	})
	t.Run("bookmark-and-paged-relist", func(t *testing.T) {
		t.Parallel()
		c := start(t, enabled+" "+check+"get", matching("8"))
		c.repair(root).ok(matching("10"))
		c.children.sendEvent("ADDED", indexedConfig("not-yet", "9"))
		c.children.sendEvent("BOOKMARK", object{"apiVersion": "v1", "kind": "ConfigMap", "metadata": object{"resourceVersion": "11"}})
		c.quiet(160 * time.Millisecond)
		c.children.sendEvent("ERROR", exchange{}.reject(410).response)
		close(c.children.done)
		first := snapshot("12", matching("8")).response
		first["metadata"].(object)["continue"] = "last"
		c.expect("GET", configsPath, nil).ok(first)
		final := c.expect("GET", configsPath, url.Values{"continue": {"last"}})
		c.quiet(120 * time.Millisecond)
		final.ok(snapshot("12").response)
		// The complete collection's RV is authoritative even when the
		// individual item is unchanged. Watch resume and status may race.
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
	for name, edit := range map[string]func(object){
		"wrong-owner": func(cm object) {
			cm["metadata"].(object)["ownerReferences"] = []object{controllerRef(greeting("other", "1", "hello"))}
		},
		"stale-owner": func(cm object) {
			owner := controllerRef(root)
			owner["uid"] = "previous-incarnation"
			cm["metadata"].(object)["ownerReferences"] = []object{owner}
		},
		"wrong-message": func(cm object) { cm["data"].(object)["message"] = "stale" },
		"terminating":   func(cm object) { cm["metadata"].(object)["deletionTimestamp"] = deletingAt },
	} {
		t.Run("unchanged-"+name, func(t *testing.T) {
			cm := matching("8")
			edit(cm)
			c := start(t, enabled+" "+check+"list", cm)
			live := c.begin(root, true)
			before := time.Now()
			live.ok(matching("9"))
			retry := c.get("kai")
			checkDelay(t, before, 80*time.Millisecond, 2*time.Second)
			c.stop(retry)
		})
	}
	t.Run("failed-write-releases", func(t *testing.T) {
		c := start(t, enabled+" "+check+"list --retry-base-ms=20", matching("8"))
		c.repair(root).reject(409)
		c.get("kai").ok(root)
		c.expect("GET", configsPath+"/kai", nil).ok(matching("8"))
		c.stop(c.ready("kai"))
	})
	t.Run("failed-write-releases-waiter", func(t *testing.T) {
		peer := greeting("peer", "5", "hello", greetingFinalizer)
		other := greetingConfig(peer, "7", "hello")
		c := start(t, enabled+" "+check+"list --workers=2 --retry-base-ms=5000", matching("8"), other)
		write := c.repair(root)
		c.begin(peer, true).ok(other)
		c.quiet(120 * time.Millisecond)
		write.reject(409)
		// No observation is due for a failed write. A pending List can
		// complete without waiting for the writer's next attempt.
		c.stop(c.ready("peer"))
	})
	t.Run("signal", func(t *testing.T) {
		c := start(t, enabled+" "+check+"get", matching("8"))
		c.repair(root).ok(matching("10"))
		c.quiet(220 * time.Millisecond)
		start := time.Now()
		c.stop()
		checkDelay(t, start, 0, 2*time.Second)
	})
	for field, value := range map[string]string{"resourceVersion": "opaque", "name": "wrong", "namespace": "wrong"} {
		t.Run("ack-"+field, func(t *testing.T) {
			c := start(t, enabled+" "+check+"get --max-attempts=1", matching("8"))
			ack := matching("10")
			ack["metadata"].(object)[field] = value
			c.repair(root).ok(ack)
			c.finish(true)
		})
	}
	t.Run("manager", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", devController+sharedFlags+" "+enabled, false)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("1"))
		w := a.watch("1")
		w.sendEvent("ADDED", personObject("kai", "2", object{"message": "hello"}, nil))
		a.patch("kai", "2", object{key: "hello"}).ok(personObject("kai", "3", object{"message": "hello"}, object{key: "hello"}))
		w.sendEvent("MODIFIED", personObject("kai", "3", object{"message": "hello"}, object{key: "hello"}))
		close(w.done)
		stopManager(a, syscall.SIGTERM, a.watch("3"))
	})
	for name, flags := range map[string]string{
		"manager-no-watch":  devController + " --cache " + enabled,
		"manager-no-share":  devController + " --cache --watch " + enabled,
		"manager-no-cache":  devController + " --share-informers --watch " + enabled,
		"manager-duplicate": devController + sharedFlags + " " + enabled + " " + enabled,
		"manager-assigned":  devController + sharedFlags + " " + enabled + "=true",
		"operator-no-watch": "dev " + enabled, "operator-confirm-no-watch": "dev " + check + "get",
		"operator-empty": "dev --watch " + check, "operator-unknown": "dev --watch " + check + "live",
		"operator-repeated": "dev --watch " + check + "list " + check + "get",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			command, _, _ := strings.Cut(name, "-")
			startRuntime(t, binary, command, flags, false).finish(true)
		})
	}
}
