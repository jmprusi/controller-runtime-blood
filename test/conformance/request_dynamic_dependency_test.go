package conformance

import (
	"net/http"
	"net/url"
	"syscall"
	"testing"
)

func TestRequestDynamicDependency(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope     = personVersion + " Person dev"
		discovery = "/apis/lab.example/v1"
		flag      = " --watch-dependency=v1,ConfigMap,site"
		watching  = " --watch" + flag
		full      = "application/json"
	)
	start := func(t *testing.T, metadata bool) (*reconcileAPI, request, string) {
		t.Helper()
		args := scope + watching
		accept, listAccept := full, full
		snapshot := personList("root")
		if metadata {
			args += " --metadata-only"
			accept, listAccept = acceptPartial, acceptPartialList
			snapshot = partialList("root")
		}
		a := startRuntime(t, binary, "requests", args, false)
		a.discover(discovery, groupDiscovery, people)
		expectAccept(t, a.expect("GET", people, nil), listAccept).ok(snapshot)
		return a, expectAccept(t, a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"], accept), accept
	}
	// The initial snapshot wakes all subscribers and starts the secondary
	// watch in either order. The root GET is the only per-object request.
	sync := func(a *reconcileAPI, path, rv, accept string, p object) request {
		a.t.Helper()
		read, stream := a.receive("GET", "live key"), a.receive("GET", "watch")
		if read.URL.Path == path {
			read, stream = stream, read
		}
		if read.Method != "GET" || read.URL.Path != a.root+"/kai" || stream.Method != "GET" || stream.URL.Path != path {
			a.t.Fatalf("unexpected %s and %s", read.URL, stream.URL)
		}
		a.checkRequest(read, nil)
		a.checkRequest(stream, url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {rv}})
		expectAccept(a.t, stream, full).ResponseWriter.(http.Flusher).Flush()
		expectAccept(a.t, read, accept).ok(p)
		return stream
	}
	for mode, metadata := range map[string]bool{"full": false, "metadata": true} {
		t.Run(mode, func(t *testing.T) {
			a, r, accept := start(t, metadata)
			p := ownerRoot("kai")
			if metadata {
				p = partialObject(p)
			}
			r.sendEvent("ADDED", p)
			expectAccept(t, a.get("kai"), accept).ok(p)
			a.discover("/api/v1", coreDiscovery, people)
			expectAccept(t, a.expect("GET", configsPath, nil), full).ok(snapshot("items").response)
			s := sync(a, configsPath, "items", accept, p)
			// A non-matching event advances the cursor without a callback.
			s.sendEvent("ADDED", indexedConfig("unrelated", "2"))
			close(s.done)
			next := expectAccept(t, a.ownedRequests(map[string]string{configsPath: "2"})[configsPath], full)
			for i, typ := range []string{"ADDED", "MODIFIED", "DELETED"} {
				next.sendEvent(typ, indexedConfig("site", []string{"3", "4", "5"}[i]))
				expectAccept(t, a.get("kai"), accept).ok(p)
			}
			gone := indexedPerson("kai", "6", "none")
			if metadata {
				gone = partialObject(gone)
			}
			r.sendEvent("DELETED", gone)
			expectAccept(t, a.get("kai"), accept).reject(404)
			disconnected(t, next)
			stopManager(a, syscall.SIGTERM, r)
		})
	}
	t.Run("replacement-and-tombstone", func(t *testing.T) {
		a, r, _ := start(t, false)
		p := ownerRoot("kai")
		r.sendEvent("ADDED", p)
		replacement := indexedPerson("kai", "2", "site")
		replacement["metadata"].(object)["uid"] = "replacement"
		a.get("kai").ok(replacement)
		// The name matches but a stale callback cannot create a subscription.
		r.sendEvent("ADDED", ownerRoot("missing"))
		a.get("missing").reject(404)
		r.sendEvent("MODIFIED", replacement)
		a.get("kai").ok(replacement)
		a.discover("/api/v1", coreDiscovery, people)
		a.expect("GET", configsPath, nil).ok(snapshot("items", indexedConfig("site", "3")).response)
		s := sync(a, configsPath, "items", full, replacement)
		r.sendEvent("DELETED", indexedPerson("kai", "4", "site"))
		close(r.done)
		resume := a.scopedWatches(map[string]watchScope{"4": {people, false}})["4"]
		s.sendEvent("MODIFIED", indexedConfig("site", "5"))
		a.get("kai").ok(replacement)
		stopManager(a, syscall.SIGTERM, resume, s)
	})
	t.Run("namespaces", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", personVersion+" Person dev+prod"+watching, false)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("dev"))
		a.expect("GET", prodPeople, nil).ok(personList("prod"))
		w := a.scopedWatches(map[string]watchScope{"dev": {people, false}, "prod": {prodPeople, false}})
		s := map[string]request{}
		for _, ns := range []string{"dev", "prod"} {
			b := scopedPeople(a, ns)
			p := inNamespace(ns, ownerRoot("kai"))
			w[ns].sendEvent("ADDED", p)
			b.get("kai").ok(p)
			b.discover("/api/v1", coreDiscovery, b.root)
			path := "/api/v1/namespaces/" + ns + "/configmaps"
			b.expect("GET", path, nil).ok(snapshot(ns, inNamespace(ns, indexedConfig("site", "2"))).response)
			s[ns] = sync(b, path, ns, full, p)
		}
		w["dev"].sendEvent("DELETED", inNamespace("dev", indexedPerson("kai", "3", "site")))
		a.get("kai").reject(404)
		disconnected(t, s["dev"])
		s["prod"].sendEvent("MODIFIED", inNamespace("prod", indexedConfig("site", "4")))
		scopedPeople(a, "prod").get("kai").ok(inNamespace("prod", ownerRoot("kai")))
		stopManager(a, syscall.SIGTERM, w["dev"], w["prod"], s["prod"])
	})
	for name, args := range map[string]string{
		"once": scope + flag, "cluster": "v1 Namespace -" + watching, "duplicate": scope + watching + flag,
		"self":         scope + " --watch --watch-dependency=lab.example/v1,Person,kai",
		"missing-name": scope + " --watch --watch-dependency=v1,ConfigMap",
		"empty":        scope + " --watch --watch-dependency=v1,ConfigMap,",
		"extra":        scope + watching + ",surplus", "unsafe": scope + watching + "/other",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "requests", args, false).finish(true) })
	}
}
