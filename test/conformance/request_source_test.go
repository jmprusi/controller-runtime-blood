package conformance

import (
	"net/http"
	"net/url"
	"syscall"
	"testing"
	"time"
)

func TestRequestSource(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope     = personVersion + " Person dev"
		discovery = "/apis/lab.example/v1"
	)
	// A synchronized informer and a request source can start in either
	// order. Keep the first read blocked until both requests arrive.
	first := func(a *reconcileAPI, collection, item, selector string) (request, request) {
		a.t.Helper()
		read, stream := a.receive("GET", "injected key or watch"), a.receive("GET", "injected key or watch")
		if read.URL.Path == collection {
			read, stream = stream, read
		}
		if stream.Method != "GET" || stream.URL.Path != collection || read.Method != "GET" || read.URL.Path != item {
			a.t.Fatalf("unexpected %s and %s", stream.URL, read.URL)
		}
		query := url.Values{"allowWatchBookmarks": {"true"}, "watch": {"true"}, "resourceVersion": {"root"}}
		if selector != "" {
			query.Set("labelSelector", selector)
		}
		a.checkRequest(stream, query)
		a.checkRequest(read, nil)
		stream.ResponseWriter.(http.Flusher).Flush()
		return read, stream
	}
	t.Run("outside-selector-and-retry", func(t *testing.T) {
		const flags = " --watch --enqueue-key=outside --enqueue-key=outside --selector=team=ops --event-filter=generation --retry-base-ms=100"
		a := startRuntime(t, binary, "requests", scope+flags, true)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, url.Values{"labelSelector": {"team=ops"}}).ok(personList("root"))
		read, stream := first(a, people, people+"/outside", "team=ops")
		begin := time.Now()
		read.reject(503)
		retry := a.get("outside")
		checkDelay(t, begin, 80*time.Millisecond, time.Second)
		retry.reject(404)
		stream.sendEvent("DELETED", ownerRoot("another"))
		a.get("another").reject(404)
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("delay-after-final-page", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "requests", scope+" --watch --list-page-size=1 --enqueue-after-ms=200 --enqueue-key=job", false)
		a.discover(discovery, groupDiscovery, people)
		page := personList("root")
		page["metadata"].(object)["continue"] = "p+/="
		a.expect("GET", people, url.Values{"limit": {"1"}}).ok(page)
		last := a.expect("GET", people, url.Values{"continue": {"p+/="}, "limit": {"1"}})
		select {
		case r := <-a.requests:
			t.Fatalf("work before list completed: %s", r.URL)
		case <-a.exited:
			t.Fatal("source ended before sync")
		case <-time.After(260 * time.Millisecond):
		}
		begin := time.Now()
		last.ok(personList("root"))
		read, stream := first(a, people, people+"/job", "")
		checkDelay(t, begin, 175*time.Millisecond, time.Second)
		read.reject(404)
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("same-key-burst", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", scope+" --watch --workers=2 --enqueue-key=kai", false)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("root"))
		held, stream := first(a, people, people+"/kai", "")
		for _, rv := range []string{"1", "2", "3"} {
			stream.sendEvent("MODIFIED", indexedPerson("kai", rv, "value"))
		}
		close(stream.done)
		resumed := a.scopedWatches(map[string]watchScope{"3": {people, false}})["3"]
		held.reject(404)
		a.get("kai").reject(404)
		resumed.sendEvent("DELETED", ownerRoot("marker"))
		a.get("marker").reject(404)
		stopManager(a, syscall.SIGTERM, resumed)
	})
	t.Run("wildcard", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", personVersion+" Person * --watch --enqueue-key=dev/kai --enqueue-key=prod/kai", false)
		a.discover(discovery, groupDiscovery, allPeople)
		a.expect("GET", allPeople, nil).ok(personList("root"))
		read, stream := first(a, allPeople, people+"/kai", "")
		read.reject(404)
		scopedPeople(a, "prod").get("kai").reject(404)
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("cluster", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", "v1 Namespace - --watch --enqueue-key=dev", false)
		a.discover("/api/v1", coreDiscovery, namespaces)
		a.expect("GET", namespaces, nil).ok(object{"apiVersion": "v1", "kind": "NamespaceList", "metadata": object{"resourceVersion": "root"}, "items": []object{}})
		read, stream := first(a, namespaces, namespaces+"/dev", "")
		read.reject(404)
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("cancel-timer", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", scope+" --watch --enqueue-key=late --enqueue-after-ms=3600000", false)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("root"))
		s := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
		s.sendEvent("ADDED", ownerRoot("now"))
		a.get("now").reject(404)
		begin := time.Now()
		stopManager(a, syscall.SIGTERM, s)
		checkDelay(t, begin, 0, time.Second)
	})
	const watch = scope + " --watch --enqueue-key="
	const wildcard = personVersion + " Person * --watch --enqueue-key="
	for name, args := range map[string]string{
		"no-watch": scope + " --enqueue-key=job", "empty": watch, "slash": watch + "dev/job", "unsafe": watch + "..", "encoded": watch + "bad%2Fname",
		"cluster-slash": "v1 Namespace - --watch --enqueue-key=dev/name", "no-scope": wildcard + "job", "bad-scope": wildcard + "bad.ns/job", "many-slashes": wildcard + "dev/name/extra",
		"no-key": scope + " --watch --enqueue-after-ms=10", "zero": watch + "job --enqueue-after-ms=0", "overflow": watch + "job --enqueue-after-ms=3600001",
		"duplicate-delay": watch + "job --enqueue-after-ms=1 --enqueue-after-ms=2",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "requests", args, false).finish(true) })
	}
}
