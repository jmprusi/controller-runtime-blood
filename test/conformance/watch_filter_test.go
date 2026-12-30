package conformance

import (
	"syscall"
	"testing"
)

func TestWatchFilter(t *testing.T) {
	binary := clientBinary(t)
	const (
		discovery = "/apis/lab.example/v1"
		reader    = personVersion + " Person dev --watch --selector=" + label + "=true --map-request=v1,ConfigMap,data.value"
		filter    = " --watch-filter=requests,v1,ConfigMap,"
		owned     = " --watch-filter=dev-sync,apps/v1,Deployment,"
	)
	// Use a direct map so even a key outside the root selector is observable.
	start := func(t *testing.T, opts string, initial []object, reads ...object) (*reconcileAPI, request, request) {
		t.Helper()
		a := startRuntime(t, binary, "requests", reader+opts, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		a.page("").ok(personList("root"))
		a.expect("GET", configsPath, nil).ok(snapshot("items", initial...).response)
		w := a.ownedRequests(map[string]string{people: "root", configsPath: "items"}, reads...)
		return a, w[people], w[configsPath]
	}
	resume := func(a *reconcileAPI, w request, rv string) request {
		a.t.Helper()
		close(w.done)
		return a.ownedRequests(map[string]string{configsPath: rv})[configsPath]
	}
	t.Run("create", func(t *testing.T) {
		a, r, w := start(t, filter+"create", []object{dynamicConfig("link", "1", "first")}, ownerRoot("first"))
		w.sendEvent("MODIFIED", dynamicConfig("link", "2", "second"))
		w.sendEvent("DELETED", indexedConfig("link", "3"))
		w = resume(a, w, "3")
		w.sendEvent("ADDED", dynamicConfig("link", "4", "again"))
		a.get("again").reject(404)
		stopManager(a, syscall.SIGTERM, r, w)
	})
	t.Run("update-replacement", func(t *testing.T) {
		a, r, w := start(t, filter+"update", []object{dynamicConfig("link", "1", "old")})
		w.sendEvent("MODIFIED", dynamicConfig("link", "1", "ignored"))
		next := dynamicConfig("link", "2", "new")
		next["metadata"].(object)["uid"] = "replacement"
		w.sendEvent("MODIFIED", next)
		a.ownedRequests(nil, ownerRoot("old"), ownerRoot("new"))
		w.sendEvent("ADDED", dynamicConfig("other", "3", "skipped"))
		w.sendEvent("MODIFIED", dynamicConfig("other", "4", "mapped"))
		a.ownedRequests(nil, ownerRoot("skipped"), ownerRoot("mapped"))
		stopManager(a, syscall.SIGTERM, r, w)
	})
	for _, event := range []string{"delete", "unknown-delete"} {
		t.Run(event, func(t *testing.T) {
			a, r, w := start(t, filter+event, []object{dynamicConfig("link", "1", "old"), dynamicConfig("other", "2", "lost")})
			w.sendEvent("MODIFIED", dynamicConfig("link", "3", "latest"))
			stale := indexedConfig("link", "4")
			stale["metadata"].(object)["uid"] = "stale"
			w.sendEvent("DELETED", stale)
			w = resume(a, w, "4")
			w.sendEvent("DELETED", indexedConfig("link", "5"))
			if event == "delete" {
				a.get("latest").reject(404)
			}
			w.sendEvent("DELETED", dynamicConfig("unseen", "6", "tombstone"))
			if event == "delete" {
				a.get("tombstone").reject(404)
			}
			w.sendEvent("ERROR", exchange{}.reject(410).response)
			close(w.done)
			a.expect("GET", configsPath, nil).ok(snapshot("fresh", dynamicConfig("new", "7", "skip")).response)
			next := a.ownedRequests(map[string]string{configsPath: "fresh"}, ownerRoot("lost"))[configsPath]
			stopManager(a, syscall.SIGTERM, r, next)
		})
	}
	t.Run("or-and-root-filter", func(t *testing.T) {
		a, r, w := start(t, filter+"labels"+filter+"annotations"+" --event-filter=generation", nil)
		link := func(rv, to string, labels, annotations object) object {
			x := dynamicConfig("link", rv, to)
			m := x["metadata"].(object)
			m["labels"], m["annotations"] = labels, annotations
			return x
		}
		w.sendEvent("ADDED", link("1", "initial", object{}, object{}))
		a.get("initial").reject(404)
		w.sendEvent("MODIFIED", link("2", "silent", object{}, object{}))
		w = resume(a, w, "2")
		matching := object{"team": "new"}
		w.sendEvent("MODIFIED", link("3", "next", matching, object{}))
		a.ownedRequests(nil, ownerRoot("silent"), ownerRoot("next"))
		w.sendEvent("MODIFIED", link("4", "after", matching, object{"note": "changed"}))
		a.ownedRequests(nil, ownerRoot("next"), ownerRoot("after"))
		// Primary changes use the separate generation predicate.
		p := ownerRoot("primary")
		r.sendEvent("ADDED", p)
		a.get("primary").ok(p)
		p["metadata"].(object)["resourceVersion"] = "2"
		p["metadata"].(object)["labels"].(object)["other"] = "new"
		r.sendEvent("MODIFIED", p)
		close(r.done)
		stopManager(a, syscall.SIGTERM, a.watch("2"), w)
	})
	t.Run("resource-version", func(t *testing.T) {
		a, r, w := start(t, filter+"resource-version", nil)
		w.sendEvent("ADDED", dynamicConfig("link", "1", "kai"))
		a.get("kai").reject(404)
		w.sendEvent("MODIFIED", dynamicConfig("link", "2", "kai"))
		a.get("kai").reject(404)
		stopManager(a, syscall.SIGTERM, r, w)
	})

	for mode, sharing := range map[string]string{"direct": "", "shared": " --share-informers"} {
		t.Run(mode+"-owner-generation", func(t *testing.T) {
			a := startRuntime(t, binary, "manager", ownedManager+sharing+owned+"generation", false)
			a.discover(discovery, groupDiscovery, people)
			a.discover("/apis/apps/v1", appsDiscovery, people)
			old, silent, last := ownerRoot("old"), ownerRoot("silent"), ownerRoot("last")
			a.page("").ok(personList("root", old, silent, last))
			a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps"))
			streams := a.ownedRequests(map[string]string{people: "root", deploymentPath: "deps"})
			w := streams[deploymentPath]
			send := func(kind, rv string, generation int, root object) {
				d := ownedItem("Deployment", "dep", rv, controllerRef(root))
				d["metadata"].(object)["generation"] = generation
				w.sendEvent(kind, d)
			}
			send("ADDED", "1", 1, old)
			a.get("old").ok(old)
			send("MODIFIED", "2", 1, silent)
			close(w.done)
			w = a.ownedRequests(map[string]string{deploymentPath: "2"})[deploymentPath]
			// Suppressed owner changes still replace the old association.
			send("MODIFIED", "3", 2, last)
			a.ownedRequests(nil, silent, last)
			stopManager(a, syscall.SIGTERM, streams[people], w)
		})
	}
	t.Run("shared-independent-subscribers", func(t *testing.T) {
		const flags = ownedManager + " --share-informers " + ownerController + " --owns=owners,apps/v1,Deployment" + owned + "create --watch-filter=owners,apps/v1,Deployment,delete"
		a := startRuntime(t, binary, "manager", flags, false)
		for range 2 {
			a.discover(discovery, groupDiscovery, people)
			a.discover("/apis/apps/v1", appsDiscovery, people)
		}
		p := ownerRoot("kai")
		p["spec"].(object)["owner"] = "team"
		p["metadata"].(object)["annotations"].(object)[ownerKey] = "team"
		a.page("").ok(personList("roots", p))
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps"))
		s := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps"})
		w := s[deploymentPath]
		// Expose the admitted registration via an intentionally drifting
		// live row. Only the matching policy can produce each patch.
		for _, step := range []struct{ event, rv, annotation, want string }{
			{"ADDED", "2", key, "current"}, {"DELETED", "3", ownerKey, "team"},
		} {
			w.sendEvent(step.event, ownedItem("Deployment", "dep", step.rv, controllerRef(p)))
			live := ownerRoot("kai")
			live["spec"].(object)["owner"] = "team"
			delete(live["metadata"].(object), "annotations")
			live["metadata"].(object)["resourceVersion"] = step.rv
			a.get("kai").ok(live)
			a.patch("kai", step.rv, object{step.annotation: step.want}).ok(p)
			close(w.done)
			w = a.ownedRequests(map[string]string{deploymentPath: step.rv})[deploymentPath]
		}
		stopManager(a, syscall.SIGTERM, s[people], w)
	})
	t.Run("filtered-map-still-indexed", func(t *testing.T) {
		const count = " --cache-count=dev-sync,apps/v1,Deployment,spec.source.keys,spec.binding.keys"
		a := startRuntime(t, binary, "manager", devController+sharedFlags+owned+"delete"+count, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.page("").ok(personList("roots"))
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps"))
		s := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps"})
		w := s[deploymentPath]
		w.sendEvent("ADDED", indexedDeployment("dep", "1", "old"))
		w.sendEvent("MODIFIED", indexedDeployment("dep", "2", "match"))
		close(w.done)
		w = a.ownedRequests(map[string]string{deploymentPath: "2"})[deploymentPath]
		// The root arrives after a suppressed update. Its reverse join
		// and count must both see the latest cached secondary.
		p := indexedPerson("kai", "3", "match")
		s[people].sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.patch("kai", "3", object{key: "1"}).ok(p)
		w.sendEvent("DELETED", ownedItem("Deployment", "dep", "4"))
		a.get("kai").ok(p)
		a.patch("kai", "3", object{key: "0"}).ok(p)
		stopManager(a, syscall.SIGTERM, s[people], w)
	})
	for mode, extra := range map[string]string{
		"unknown": owned + "never", "empty": owned, "extra": owned + "labels,extra",
		"duplicate":        owned + "labels" + owned + "labels",
		"primary":          " --watch-filter=dev-sync,lab.example/v1,Person,labels",
		"other-controller": " --watch-filter=other,apps/v1,Deployment,update",
		"unregistered":     " --watch-filter=dev-sync,v1,Pod,create",
		"dynamic-only":     " --share-informers" + watchValueFlag + " --watch-filter=dev-sync,v1,ConfigMap,delete",
	} {
		t.Run("invalid-"+mode, func(t *testing.T) {
			startRuntime(t, binary, "manager", ownedManager+extra, false).finish(true)
		})
	}
	for mode, extra := range map[string]string{
		"controller": " --watch-filter=dev-sync,v1,ConfigMap,labels",
		"unknown":    filter + "never", "duplicate": filter + "update" + filter + "update",
		"primary": " --watch-filter=requests,lab.example/v1,Person,create",
	} {
		t.Run("invalid-request-"+mode, func(t *testing.T) {
			startRuntime(t, binary, "requests", reader+extra, false).finish(true)
		})
	}
}
