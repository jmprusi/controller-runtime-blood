package conformance

import (
	"net/url"
	"syscall"
	"testing"
	"time"
)

func TestManagerMixed(t *testing.T) {
	binary := clientBinary(t)
	const (
		discovery  = "/apis/lab.example/v1"
		writer     = "--controller=writer,lab.example/v1,Greeting,dev,greeting"
		reader     = "--controller=reader,lab.example/v1,Greeting,dev,requests"
		mixed      = writer + " " + reader + " --workers=1"
		readPeople = "--controller=reads,lab.example/v1,Person,dev,requests"
	)
	discover := func(a *reconcileAPI) {
		for range 2 {
			a.discover(discovery, greetingDiscovery, greetings)
		}
	}
	// The requests policy looks up a key even if a sibling immediately
	// patches its status. Hold both requests to prove independent queues.
	pair := func(a *reconcileAPI) request {
		a.t.Helper()
		read, write := a.receive("GET", "live key or status"), a.receive("PATCH", "live key or status")
		if read.Method == "PATCH" {
			read, write = write, read
		}
		if read.Method != "GET" || read.URL.Path != greetings+"/kai" || write.Method != "PATCH" || write.URL.Path != greetings+"/kai/status" {
			a.t.Fatalf("unexpected requests %s %s and %s %s", read.Method, read.URL, write.Method, write.URL)
		}
		a.checkRequest(read, nil)
		a.checkRequest(write, nil)
		checkPatch(a.t, write.Request, object{"metadata": object{"resourceVersion": "1"}, "status": object{
			"observedGeneration": float64(3), "ready": false, "reason": "InvalidSpec",
		}})
		write.ok(greeting("kai", "2", nil))
		return read
	}
	t.Run("one-shot", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", mixed+" --cache", true)
		discover(a)
		x, y := a.expect("GET", greetings, nil), a.expect("GET", greetings, nil)
		p := greeting("kai", "1", nil)
		x.ok(greetingList("roots", p))
		y.ok(greetingList("roots", p))
		pair(a).reject(404)
		a.finish(false)
	})
	t.Run("shared-independent-and-delete", func(t *testing.T) {
		a, address := probedManager(t, binary, mixed+sharedFlags+" --ready-check=writer,controller,writer --ready-check=reader,controller,reader")
		discover(a)
		page := a.expect("GET", greetings, nil)
		checkProbe(t, address, "GET", "/healthz", 200)
		checkProbe(t, address, "GET", "/readyz", 503)
		page.ok(greetingList("roots"))
		watch := func(rv string) request { return a.scopedWatches(map[string]watchScope{rv: {greetings, false}})[rv] }
		r := watch("roots")
		probeBody(t, address, "/readyz?verbose", 200, "[+]writer ok\n[+]reader ok\nok\n")
		r.sendEvent("ADDED", greeting("kai", "1", nil))
		held := pair(a)
		updated := greeting("kai", "3", false)
		updated["metadata"].(object)["generation"] = 4
		r.sendEvent("MODIFIED", updated)
		operatorMutation(a, "PATCH", greetings+"/kai/status", object{"metadata": object{"resourceVersion": "3"}, "status": greetingStatus(4, "InvalidSpec")}).ok(updated)
		r.sendEvent("DELETED", greeting("kai", "4", false))
		close(r.done)
		next := watch("4")
		held.reject(404)
		a.get("kai").reject(404)
		// With the root now absent only the keyed controller should run.
		next.sendEvent("DELETED", greeting("unseen", "5", nil))
		blocked := a.get("unseen")
		stopManager(a, syscall.SIGTERM, next, blocked)
	})
	t.Run("annotation-and-projected-peer", func(t *testing.T) {
		const projected = " --controller=meta,lab.example/v1,Person,dev,requests --metadata-only=meta,lab.example/v1,Person"
		const selected = " --watch-label-selector=reads,lab.example/v1,Person," + label + "=true --watch-label-selector=meta,lab.example/v1,Person," + label + "=true"
		a := startRuntime(t, binary, "manager", devController+" "+readPeople+projected+selected+sharedFlags, false)
		for range 3 {
			a.discover(discovery, groupDiscovery, people)
		}
		expectAccept(t, a.page(""), "application/json").ok(personList("full"))
		expectAccept(t, a.page(""), acceptPartialList).ok(partialList("meta"))
		w := a.scopedWatches(map[string]watchScope{"full": {people, true}, "meta": {people, true}})
		expectAccept(t, w["meta"], acceptPartial)
		expectAccept(t, w["full"], "application/json")
		p := indexedPerson("kai", "1", "site")
		p["spec"].(object)["message"] = "new"
		w["full"].sendEvent("ADDED", p)
		read, patch := a.receive("GET", "read or patch"), a.receive("PATCH", "read or patch")
		if read.Method == "PATCH" {
			read, patch = patch, read
		}
		if read.Method != "GET" || patch.Method != "PATCH" || read.URL.Path != people+"/kai" || patch.URL.Path != people+"/kai" {
			t.Fatalf("unexpected %s %s and %s %s", read.Method, read.URL, patch.Method, patch.URL)
		}
		a.checkRequest(read, nil)
		a.checkRequest(patch, nil)
		expectAccept(t, read, "application/json")
		checkPatch(t, patch.Request, object{"metadata": object{"resourceVersion": "1", "annotations": object{key: "new"}}})
		w["meta"].sendEvent("ADDED", partialObject(p))
		expectAccept(t, a.get("kai"), acceptPartial).ok(partialObject(p))
		read.ok(p)
		patch.ok(p)
		stopManager(a, syscall.SIGTERM, w["full"], w["meta"])
	})
	t.Run("explicit-map-wildcard", func(t *testing.T) {
		const flags = "--controller=writer,lab.example/v1,Greeting,*,greeting --map=writer,v1,ConfigMap,metadata.name,metadata.name"
		a := startRuntime(t, binary, "manager", flags+sharedFlags, false)
		a.discover(discovery, greetingDiscovery, allGreetings)
		a.discover("/api/v1", coreDiscovery, allGreetings)
		p := greeting("kai", "1", nil)
		p["status"] = greetingStatus(3, "InvalidSpec")
		a.expect("GET", allGreetings, nil).ok(greetingList("roots", p))
		a.expect("GET", allConfigs, nil).ok(snapshot("items").response)
		w := a.scopedWatches(map[string]watchScope{"roots": {allGreetings, false}, "items": {allConfigs, false}})
		w["items"].sendEvent("ADDED", indexedConfig("kai", "2"))
		live := greeting("kai", "3", "hello", greetingFinalizer)
		a.expect("GET", greetings+"/kai", nil).ok(live)
		a.expect("GET", configsPath+"/kai", nil).ok(greetingConfig(live, "4", "hello"))
		operatorMutation(a, "PATCH", greetings+"/kai/status", object{"metadata": object{"resourceVersion": "3"}, "status": greetingStatus(3, "Reconciled")}).ok(live)
		stopManager(a, syscall.SIGTERM, w["roots"], w["items"])
	})
	t.Run("cluster-key-verification", func(t *testing.T) {
		const flags = "--controller=reader,v1,Namespace,-,requests --watch-field-selector=reader,v1,Namespace,metadata.name=dev --list-page-size=1 --verify-after-ms=100"
		a := startRuntime(t, binary, "manager", flags+sharedFlags, false)
		a.discover("/api/v1", coreDiscovery, namespaces)
		q := url.Values{"limit": {"1"}, "fieldSelector": {"metadata.name=dev"}}
		a.expect("GET", namespaces, q).ok(object{"apiVersion": "v1", "kind": "NamespaceList", "metadata": object{"resourceVersion": "roots"}, "items": []object{}})
		r := a.expect("GET", namespaces, url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {"roots"}, "fieldSelector": {"metadata.name=dev"}})
		ns := object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"uid": "uid-1", "name": "dev", "resourceVersion": "1"}}
		r.sendEvent("ADDED", ns)
		first := a.get("dev")
		start := time.Now()
		first.ok(ns)
		again := a.get("dev")
		checkDelay(t, start, 80*time.Millisecond, time.Second)
		again.reject(404)
		stopManager(a, syscall.SIGTERM, r)
	})
	for name, flags := range map[string]string{
		"requires-cache": reader, "greeting-requires-cache": writer, "watch-needs-share": reader + informerFlags,
		"wrong-version":     "--controller=writer,lab.example/v2,Greeting,dev,greeting --cache",
		"wrong-kind":        "--controller=writer,lab.example/v1,Person,dev,greeting --cache",
		"cluster-greeting":  "--controller=writer,lab.example/v1,Greeting,-,greeting --cache",
		"overlap":           writer + " --controller=other,lab.example/v1,Greeting,dev,greeting --cache",
		"wildcard-overlap":  writer + " --controller=other,lab.example/v1,Greeting,*,greeting --cache",
		"verify-one-shot":   reader + " --cache --verify-after-ms=1",
		"verify-greeting":   mixed + sharedFlags + " --verify-after-ms=1",
		"request-count":     reader + sharedFlags + " --cache-count=reader,v1,ConfigMap,metadata.name,metadata.name",
		"request-watch":     reader + sharedFlags + " --watch-value=reader,v1,ConfigMap,metadata.name,data.value",
		"greeting-value":    writer + sharedFlags + " --cache-value=writer,v1,ConfigMap,metadata.name,data.value",
		"greeting-watch":    writer + sharedFlags + " --watch-count=writer,v1,ConfigMap,metadata.name,metadata.name",
		"greeting-metadata": writer + sharedFlags + " --metadata-only=writer,lab.example/v1,Greeting",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", flags, false).finish(true) })
	}
}
