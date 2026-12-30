package conformance

import (
	"net/url"
	"syscall"
	"testing"
)

func TestManagerDynamicCollection(t *testing.T) {
	binary := clientBinary(t)
	const (
		manager     = devController + sharedFlags
		count       = " --watch-collection-count=dev-sync,v1,ConfigMap"
		cluster     = " --watch-cluster-collection-count=dev-sync,v1,Namespace"
		discovery   = "/apis/lab.example/v1"
		prodConfigs = "/api/v1/namespaces/prod/configmaps"
	)
	root := func(rv string) object {
		p := ownerRoot("kai")
		p["metadata"].(object)["resourceVersion"] = rv
		return p
	}
	live := func(a *reconcileAPI, p object, want string) {
		a.t.Helper()
		a.get("kai").ok(p)
		a.patch("kai", p["metadata"].(object)["resourceVersion"].(string), object{key: want}).ok(p)
	}
	t.Run("lazy-empty-and-expiry", func(t *testing.T) {
		missing, off, terminating := ownerRoot("missing"), ownerRoot("off"), ownerRoot("terminating")
		delete(missing["metadata"].(object), "uid")
		delete(off["metadata"].(object), "labels")
		terminating["metadata"].(object)["deletionTimestamp"] = deletingAt
		a, r := startDynamic(t, binary, count, missing, off, terminating)
		r.sendEvent("ADDED", root("1"))
		a.discover("/api/v1", coreDiscovery, people)
		// An incomplete, empty page cannot prove the count is zero.
		first := snapshot("items").response
		first["metadata"].(object)["continue"] = "p+/="
		a.expect("GET", configsPath, nil).ok(first)
		a.expect("GET", configsPath, url.Values{"continue": {"p+/="}}).ok(snapshot("items").response)
		stream := dynamicSynced(a, configsPath, "items", root("2"))
		a.patch("kai", "2", object{key: "0"}).ok(root("2"))
		stream.sendEvent("ADDED", indexedConfig("unrelated", "3"))
		live(a, root("4"), "1")
		stream.sendEvent("MODIFIED", indexedConfig("unrelated", "3"))
		close(stream.done)
		stream = a.ownedRequests(map[string]string{configsPath: "3"})[configsPath]
		stream.sendEvent("DELETED", indexedConfig("unrelated", "5"))
		live(a, root("6"), "0")
		stream.sendEvent("ERROR", exchange{}.reject(410).response)
		close(stream.done)
		a.expect("GET", configsPath, nil).ok(snapshot("fresh", indexedConfig("one", "7"), indexedConfig("two", "8")).response)
		resumed := dynamicSynced(a, configsPath, "fresh", root("9"))
		a.patch("kai", "9", object{key: "2"}).ok(root("9"))
		r.sendEvent("DELETED", root("10"))
		disconnected(t, resumed)
		// A later subscriber must observe a new snapshot, not the old count.
		r.sendEvent("ADDED", root("11"))
		a.discover("/api/v1", coreDiscovery, people)
		a.expect("GET", configsPath, nil).ok(snapshot("empty").response)
		newStream := dynamicSynced(a, configsPath, "empty", root("12"))
		a.patch("kai", "12", object{key: "0"}).ok(root("12"))
		stopManager(a, syscall.SIGTERM, r, newStream)
	})
	t.Run("metadata-watch-list-selectors", func(t *testing.T) {
		const filters = " --cache-selector=dev-sync,team=blue,!retired --metadata-only=dev-sync,v1,ConfigMap --watch-label-selector=dev-sync,v1,ConfigMap,stage=prod --watch-field-selector=dev-sync,v1,ConfigMap,metadata.name!=old"
		a := startRuntime(t, binary, "manager", manager+count+filters+" --watch-list", true)
		a.discover(discovery, groupDiscovery, people)
		q := url.Values{"watch": {"true"}, "sendInitialEvents": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersionMatch": {"NotOlderThan"}, "labelSelector": {label + "=true"}}
		end := func(version, kind string) object {
			return object{"apiVersion": version, "kind": kind, "metadata": object{"resourceVersion": "4", "annotations": object{"k8s.io/initial-events-end": "true"}}}
		}
		r := a.expect("GET", people, q)
		r.sendEvent("ADDED", root("1"))
		r.sendEvent("BOOKMARK", end(personVersion, "Person"))
		a.discover("/api/v1", coreDiscovery, people)
		q.Set("labelSelector", "stage=prod")
		q.Set("fieldSelector", "metadata.name!=old")
		stream := expectAccept(t, a.expect("GET", configsPath, q), acceptPartial)
		cm := func(name, rv, team string) object {
			c := indexedConfig(name, rv)
			c["metadata"].(object)["labels"] = object{"stage": "prod", "team": team}
			return partialObject(c)
		}
		stream.sendEvent("ADDED", cm("one", "2", "blue"))
		stream.sendEvent("ADDED", cm("two", "3", "red"))
		stream.sendEvent("BOOKMARK", end(metaVersion, partialKind))
		live(a, root("5"), "1")
		// The collection changes even when local filters leave the count unchanged.
		stream.sendEvent("MODIFIED", cm("two", "6", "green"))
		// Wait for the worker's repair before publishing the next revision.
		// A GET response alone does not freeze the concurrent cache reader.
		live(a, root("7"), "1")
		stream.sendEvent("MODIFIED", cm("two", "8", "blue"))
		live(a, root("9"), "2")
		dead := cm("one", "10", "blue")
		dead["metadata"].(object)["labels"].(object)["retired"] = "true"
		stream.sendEvent("MODIFIED", dead)
		live(a, root("11"), "1")
		stopManager(a, syscall.SIGTERM, r, stream)
	})
	t.Run("wildcard-local", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", allController+sharedFlags+count, false)
		a.discover(discovery, groupDiscovery, allPeople)
		a.page("").ok(personList("roots"))
		r := a.watch("roots")
		streams := map[string]request{}
		for _, ns := range []string{"dev", "prod"} {
			p := inNamespace(ns, root("1"))
			r.sendEvent("ADDED", p)
			a.discover("/api/v1", coreDiscovery, allPeople)
			b := scopedPeople(a, ns)
			path, want := configsPath, "0"
			var rows []object
			if ns == "prod" {
				path, want = prodConfigs, "1"
				rows = []object{inNamespace(ns, indexedConfig("same", "2"))}
			}
			a.expect("GET", path, nil).ok(snapshot(ns, rows...).response)
			streams[ns] = dynamicSyncedAt(a, b.root+"/kai", path, ns, p)
			b.patch("kai", "1", object{key: want}).ok(p)
		}
		streams["dev"].sendEvent("ADDED", indexedConfig("same", "3"))
		live(scopedPeople(a, "dev"), inNamespace("dev", root("4")), "1")
		r.sendEvent("DELETED", inNamespace("dev", root("5")))
		disconnected(t, streams["dev"])
		streams["prod"].sendEvent("DELETED", inNamespace("prod", indexedConfig("same", "6")))
		live(scopedPeople(a, "prod"), inNamespace("prod", root("7")), "0")
		stopManager(a, syscall.SIGTERM, r, streams["prod"])
	})
	t.Run("wildcard-cluster", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", allController+sharedFlags+cluster, false)
		a.discover(discovery, groupDiscovery, allPeople)
		a.page("").ok(personList("roots"))
		r := a.watch("roots")
		dev, prod := scopedPeople(a, "dev"), scopedPeople(a, "prod")
		p := inNamespace("dev", root("1"))
		r.sendEvent("ADDED", p)
		a.discover("/api/v1", coreDiscovery, allPeople)
		a.expect("GET", namespaces, nil).ok(object{"apiVersion": "v1", "kind": "NamespaceList", "metadata": object{"resourceVersion": "items"}, "items": []object{}})
		s := dynamicSyncedAt(a, people+"/kai", namespaces, "items", p)
		dev.patch("kai", "1", object{key: "0"}).ok(p)
		peer := inNamespace("prod", root("2"))
		r.sendEvent("ADDED", peer)
		prod.patch("kai", "2", object{key: "0"}).ok(peer)
		s.sendEvent("ADDED", object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": "unrelated", "resourceVersion": "3", "uid": "ns-3"}})
		pending := map[string]string{people + "/kai": "dev", prodPeople + "/kai": "prod"}
		for len(pending) > 0 {
			read := a.receive("GET", "live root")
			ns, ok := pending[read.URL.Path]
			if !ok || read.Method != "GET" {
				t.Fatalf("unexpected %s %s", read.Method, read.URL)
			}
			a.checkRequest(read, nil)
			next := inNamespace(ns, root("4"))
			read.ok(next)
			scopedPeople(a, ns).patch("kai", "4", object{key: "1"}).ok(next)
			delete(pending, read.URL.Path)
		}
		stopManager(a, syscall.SIGTERM, r, s)
	})
	t.Run("shared-with-name-reader", func(t *testing.T) {
		const peer = " --controller=peer,apps/v1,Deployment,dev,message --watch-value=peer,v1,ConfigMap,spec.source.keys,data.value"
		a := startRuntime(t, binary, "manager", manager+count+peer, false)
		a.discover(discovery, groupDiscovery, people)
		b := *a
		b.discover("/apis/apps/v1", appsDiscovery, deploymentPath)
		a.page("").ok(personList("roots"))
		b.page("").ok(ownedList("Deployment", "deps"))
		w := a.scopedWatches(map[string]watchScope{"roots": {people, true}, "deps": {deploymentPath, true}})
		w["roots"].sendEvent("ADDED", root("1"))
		a.discover("/api/v1", coreDiscovery, people)
		a.expect("GET", configsPath, nil).ok(snapshot("items", dynamicConfig("site", "2", "blue")).response)
		stream := dynamicSynced(a, configsPath, "items", root("3"))
		a.patch("kai", "3", object{key: "1"}).ok(root("3"))
		d := indexedDeployment("app", "4", "site")
		d["metadata"].(object)["labels"] = object{label: "true"}
		w["deps"].sendEvent("ADDED", d)
		b.patch("app", "4", object{key: "blue"}).ok(d)
		// Only the collection subscriber should see this unrelated row.
		stream.sendEvent("ADDED", dynamicConfig("other", "5", "green"))
		live(a, root("6"), "2")
		w["roots"].sendEvent("DELETED", root("7"))
		close(w["roots"].done)
		r := a.watch("7")
		stream.sendEvent("MODIFIED", dynamicConfig("site", "8", "red"))
		b.get("app").ok(d)
		b.patch("app", "4", object{key: "red"}).ok(d)
		stopManager(a, syscall.SIGTERM, r, w["deps"], stream)
	})
	t.Run("cancel-awaited-list", func(t *testing.T) {
		a, r := startDynamic(t, binary, count)
		r.sendEvent("ADDED", root("1"))
		a.discover("/api/v1", coreDiscovery, people)
		waiting := a.expect("GET", configsPath, nil)
		r.sendEvent("DELETED", root("2"))
		disconnected(t, waiting)
		stopManager(a, syscall.SIGTERM, r)
	})
	for mode, flag := range map[string]string{
		"implicit-cluster":    " --watch-collection-count=dev-sync,v1,Namespace",
		"explicit-namespaced": " --watch-cluster-collection-count=dev-sync,v1,ConfigMap",
	} {
		t.Run("discovery-"+mode, func(t *testing.T) {
			a, r := startDynamic(t, binary, flag)
			r.sendEvent("ADDED", root("1"))
			a.discover("/api/v1", coreDiscovery, people)
			a.failed("dev-sync")
			disconnected(t, r)
		})
	}
	for name, flags := range map[string]string{
		"duplicate": manager + count + count, "mixed": manager + count + cluster,
		"value": manager + count + watchValueFlag, "field": manager + cluster + " --watch-count=dev-sync,v1,ConfigMap,metadata.name,spec.name",
		"owned": manager + count + " --owns=dev-sync,v1,ConfigMap", "mapped": manager + count + mapConfigs,
		"root":  manager + " --watch-collection-count=dev-sync,lab.example/v1,Person",
		"short": manager + " --watch-collection-count=dev-sync,v1", "extra": manager + count + ",metadata.name",
		"cluster-extra": manager + cluster + ",team=ops", "unknown": ownerController + sharedFlags + count,
		"cluster-root": clusterController + sharedFlags + " --watch-collection-count=cluster-sync,v1,ConfigMap",
		"unshared":     devController + informerFlags + count, "missing-watch": devController + " --cache --share-informers" + cluster,
		"uncached": devController + " --watch --share-informers" + count,
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", flags, false).finish(true) })
	}
}
