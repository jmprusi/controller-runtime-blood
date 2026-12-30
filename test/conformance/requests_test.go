package conformance

import (
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestRequests(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope     = personVersion + " Person dev"
		discovery = "/apis/lab.example/v1"
	)
	item := func(name, rv string) object {
		p := ownerRoot(name)
		m := p["metadata"].(object)
		delete(m, "labels")
		delete(m, "annotations")
		m["resourceVersion"] = rv
		return p
	}
	start := func(t *testing.T, args string, secure bool) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "requests", scope+" "+args, secure)
		a.discover(discovery, groupDiscovery, people)
		return a
	}
	list := func(a *reconcileAPI, items ...object) {
		a.t.Helper()
		a.expect("GET", people, nil).ok(personList("root", items...))
	}
	watch := func(a *reconcileAPI, rv string) request {
		a.t.Helper()
		return a.scopedWatches(map[string]watchScope{rv: {people, false}})[rv]
	}
	t.Run("one-shot-workers", func(t *testing.T) {
		a := start(t, "--workers=2", false)
		x, y := item("a", "1"), item("b", "2")
		list(a, x, y)
		// Keep the first read outstanding to prove worker concurrency.
		r := a.receive("GET", "initial key")
		if r.Method != "GET" || (r.URL.Path != people+"/a" && r.URL.Path != people+"/b") {
			t.Fatalf("unexpected %s %s", r.Method, r.URL)
		}
		a.checkRequest(r, nil)
		other := "a"
		if r.URL.Path == people+"/a" {
			other = "b"
		}
		a.get(other).reject(404)
		r.ok(item(strings.TrimPrefix(r.URL.Path, people+"/"), "3"))
		a.finish(false)
	})
	t.Run("selector-and-watch", func(t *testing.T) {
		const selector = "team=ops,tier!=test"
		a := start(t, "--watch --selector="+selector, true)
		p := item("kai", "1")
		p["metadata"].(object)["labels"] = object{"team": "ops"}
		a.expect("GET", people, url.Values{"labelSelector": {selector}}).ok(personList("root", p))
		read, stream := a.receive("GET", "first read or watch"), a.receive("GET", "first read or watch")
		if read.URL.Path == people {
			read, stream = stream, read
		}
		if read.Method != "GET" || stream.Method != "GET" || read.URL.Path != people+"/kai" || stream.URL.Path != people {
			t.Fatalf("unexpected %s and %s", read.URL, stream.URL)
		}
		a.checkRequest(read, nil)
		a.checkRequest(stream, url.Values{"labelSelector": {selector}, "watch": {"true"}, "resourceVersion": {"root"}, "allowWatchBookmarks": {"true"}})
		stream.ResponseWriter.(http.Flusher).Flush()
		read.ok(p)
		stream.sendEvent("DELETED", item("kai", "2"))
		a.get("kai").reject(404)
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("replacements-and-tombstones", func(t *testing.T) {
		a := start(t, "--watch", false)
		list(a)
		stream := watch(a, "root")
		stream.sendEvent("ADDED", item("kai", "1"))
		held := a.get("kai")
		replacement := item("kai", "2")
		replacement["metadata"].(object)["uid"] = "replacement"
		stream.sendEvent("MODIFIED", replacement)
		stream.sendEvent("MODIFIED", replacement)
		close(stream.done)
		stream = watch(a, "2")
		held.ok(replacement)
		a.get("kai").ok(replacement)
		// Old-UID deletes must not evict or enqueue a replacement. A
		// previously unseen tombstone still schedules a real lookup.
		stream.sendEvent("DELETED", item("kai", "3"))
		stream.sendEvent("DELETED", item("unseen", "4"))
		a.get("unseen").reject(404)
		stream.sendEvent("MODIFIED", replacement)
		gone := item("kai", "5")
		gone["metadata"].(object)["uid"] = "replacement"
		stream.sendEvent("DELETED", gone)
		a.get("kai").reject(404)
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("relist-diff", func(t *testing.T) {
		a := start(t, "--watch", false)
		list(a)
		r := watch(a, "root")
		for _, name := range []string{"removed", "changed", "stable"} {
			p := item(name, "1")
			r.sendEvent("ADDED", p)
			a.get(name).ok(p)
		}
		r.sendEvent("ERROR", exchange{}.reject(410).response)
		close(r.done)
		page := personList("fresh", item("stable", "1"), item("changed", "2"))
		page["metadata"].(object)["continue"] = "p+/="
		a.expect("GET", people, nil).ok(page)
		a.expect("GET", people, url.Values{"continue": {"p+/="}}).ok(personList("fresh", item("added", "3")))
		pending := map[string]bool{"changed": true, "removed": true, "added": true}
		var resumed request
		for len(pending) > 0 || resumed.Request == nil {
			got := a.receive("GET", "relist read or watch")
			if got.Method == "GET" && got.URL.Path == people && resumed.Request == nil {
				a.checkRequest(got, url.Values{"watch": {"true"}, "resourceVersion": {"fresh"}, "allowWatchBookmarks": {"true"}})
				got.ResponseWriter.(http.Flusher).Flush()
				resumed = got
				continue
			}
			name := strings.TrimPrefix(got.URL.Path, people+"/")
			if got.Method != "GET" || !pending[name] || got.URL.Path != people+"/"+name {
				t.Fatalf("unexpected %s %s", got.Method, got.URL)
			}
			a.checkRequest(got, nil)
			delete(pending, name)
			if name == "removed" {
				got.reject(404)
			} else {
				got.ok(item(name, "4"))
			}
		}
		stopManager(a, syscall.SIGTERM, resumed)
	})
	t.Run("wildcard", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", personVersion+" Person *", false)
		a.discover(discovery, groupDiscovery, allPeople)
		a.expect("GET", allPeople, nil).ok(personList("roots", item("kai", "1"), inNamespace("prod", item("kai", "2"))))
		scopedPeople(a, "dev").get("kai").reject(404)
		scopedPeople(a, "prod").get("kai").reject(404)
		a.finish(false)
	})
	t.Run("cluster", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", "v1 Namespace -", false)
		a.discover("/api/v1", coreDiscovery, namespaces)
		ns := object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": "dev", "uid": "ns-dev", "resourceVersion": "1"}}
		a.expect("GET", namespaces, nil).ok(object{"apiVersion": "v1", "kind": "NamespaceList", "metadata": object{"resourceVersion": "2"}, "items": []object{ns}})
		a.get("dev").ok(ns)
		a.finish(false)
	})
	t.Run("unbounded-default", func(t *testing.T) {
		a := start(t, "--retry-base-ms=10 --retry-max-ms=20", false)
		list(a, item("kai", "1"))
		for _, code := range []int{403, 409, 503, 429} {
			a.get("kai").reject(code)
		}
		a.get("kai").reject(404)
		a.finish(false)
	})
	t.Run("retire-terminal-and-exhausted", func(t *testing.T) {
		a := start(t, "--max-attempts=2 --retry-base-ms=100", false)
		list(a, item("retry", "1"), item("terminal", "2"), item("peer", "3"))
		r := a.get("retry")
		begin := time.Now()
		r.reject(403)
		a.get("terminal").reject(400)
		a.get("peer").ok(item("peer", "4"))
		last := a.get("retry")
		checkDelay(t, begin, 80*time.Millisecond, time.Second)
		last.reject(503)
		a.finish(false)
	})
	t.Run("requeue-after-until-missing", func(t *testing.T) {
		a := start(t, "--watch --verify-after-ms=120", false)
		list(a)
		r := watch(a, "root")
		p := item("kai", "1")
		r.sendEvent("ADDED", p)
		first := a.get("kai")
		begin := time.Now()
		first.ok(p)
		second := a.get("kai")
		checkDelay(t, begin, 100*time.Millisecond, time.Second)
		second.reject(404)
		select {
		case extra := <-a.requests:
			t.Fatalf("unexpected %s after 404", extra.URL)
		case <-a.exited:
			t.Fatal("watch stopped after 404")
		case <-time.After(230 * time.Millisecond):
		}
		r.sendEvent("MODIFIED", item("kai", "2"))
		held := a.get("kai")
		stopManager(a, syscall.SIGTERM, r, held)
	})
	t.Run("retry-order-while-busy", func(t *testing.T) {
		a := start(t, "--watch --workers=1 --retry-base-ms=100 --retry-max-ms=100", false)
		list(a)
		r := watch(a, "root")
		r.sendEvent("ADDED", item("a", "1"))
		a.get("a").reject(503)
		r.sendEvent("ADDED", item("b", "2"))
		held := a.get("b")
		// Once the retry is due, C wakes the dispatcher. It must put A
		// back into the ready queue before processing the next event D.
		select {
		case extra := <-a.requests:
			t.Fatalf("concurrent read with one worker: %s", extra.URL)
		case <-a.exited:
			t.Fatal("exited while waiting for retry")
		case <-time.After(200 * time.Millisecond):
		}
		r.sendEvent("ADDED", item("c", "3"))
		r.sendEvent("ADDED", item("d", "4"))
		close(r.done)
		resumed := watch(a, "4")
		held.reject(404)
		for _, name := range []string{"c", "a", "d"} {
			a.get(name).reject(404)
		}
		stopManager(a, syscall.SIGTERM, resumed)
	})
	t.Run("cancel-delayed-retry", func(t *testing.T) {
		a := start(t, "--watch --retry-base-ms=30000", false)
		list(a)
		r := watch(a, "root")
		r.sendEvent("ADDED", item("kai", "1"))
		a.get("kai").reject(503)
		r.sendEvent("ADDED", item("other", "2"))
		a.get("other").reject(404)
		stopManager(a, syscall.SIGTERM, r)
	})
	for name, flags := range map[string]string{
		"verify-no-watch": "--verify-after-ms=100", "bad-selector": "--selector=bad!!", "empty-selector": "--selector=",
		"duplicate-selector": "--selector=a --selector=b", "duplicate-watch": "--watch --watch", "unknown": "--cache",
		"workers": "--workers=0", "attempts": "--max-attempts=0", "retry": "--retry-base-ms=10 --retry-max-ms=5",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "requests", scope+" "+flags, false).finish(true) })
	}
}
