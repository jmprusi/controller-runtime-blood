package conformance

import (
	"syscall"
	"testing"
)

func TestManagerMapFrom(t *testing.T) {
	binary := clientBinary(t)
	const (
		discovery   = "/apis/lab.example/v1"
		prodConfigs = "/api/v1/namespaces/prod/configmaps"
		mapProd     = " --map-from=dev-sync,v1,ConfigMap,prod,data.value,spec.binding.keys"
	)
	ns := func(name, rv string) object {
		return object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": name, "resourceVersion": rv, "uid": "ns-" + name, "labels": object{label: "true"}}}
	}
	nsList := func(rv string, items ...object) object {
		return object{"apiVersion": "v1", "kind": "NamespaceList", "metadata": object{"resourceVersion": rv}, "items": append([]object{}, items...)}
	}
	t.Run("cluster-source-all-roots", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", allController+sharedFlags+" --map-from=dev-sync,v1,Namespace,-,metadata.name,spec.binding.keys", false)
		a.discover(discovery, groupDiscovery, allPeople)
		a.discover("/api/v1", coreDiscovery, allPeople)
		dev, prod := inNamespace("dev", indexedPerson("kai", "1", "site")), inNamespace("prod", indexedPerson("kai", "2", "site"))
		a.page("").ok(personList("roots", dev, prod))
		a.expect("GET", namespaces, nil).ok(nsList("source"))
		streams := a.scopedWatches(map[string]watchScope{"roots": {allPeople, true}, "source": {namespaces, false}})
		streams["source"].sendEvent("ADDED", ns("site", "3"))
		// The join keys are global, but the live reads and UID pins are not.
		want := map[string]object{people + "/kai": dev, prodPeople + "/kai": prod}
		for len(want) > 0 {
			r := a.receive("GET", "matched root")
			p, ok := want[r.URL.Path]
			if !ok || r.Method != "GET" {
				t.Fatalf("unexpected %s %s", r.Method, r.URL)
			}
			a.checkRequest(r, nil)
			r.ok(p)
			delete(want, r.URL.Path)
		}
		stopManager(a, syscall.SIGTERM, streams["roots"], streams["source"])
	})
	t.Run("all-sources-cluster-root", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", clusterController+informerFlags+" --map-from=cluster-sync,v1,ConfigMap,*,data.value,metadata.name", false)
		a.discover("/api/v1", coreDiscovery, namespaces)
		a.discover("/api/v1", coreDiscovery, namespaces)
		site, other := ns("site", "1"), ns("other", "2")
		a.page("").ok(nsList("roots", site, other))
		a.expect("GET", allConfigs, nil).ok(snapshot("source").response)
		streams := a.scopedWatches(map[string]watchScope{"roots": {namespaces, true}, "source": {allConfigs, false}})
		r := streams["source"]
		for _, row := range []struct {
			scope, target string
			root          object
		}{{"dev", "site", site}, {"prod", "other", other}} {
			r.sendEvent("ADDED", inNamespace(row.scope, dynamicConfig("same", row.scope, row.target)))
			a.get(row.target).ok(row.root)
		}
		// A tombstone may omit the field. Read it from the correct cached row.
		r.sendEvent("DELETED", inNamespace("dev", indexedConfig("same", "3")))
		a.get("site").ok(site)
		stopManager(a, syscall.SIGTERM, streams["roots"], r)
	})
	t.Run("different-namespaces", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", devController+sharedFlags+mapProd, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		x, y := indexedPerson("alex", "1", "a"), indexedPerson("blair", "2", "b")
		a.page("").ok(personList("roots", x, y))
		a.expect("GET", prodConfigs, nil).ok(snapshot("source").response)
		streams := a.ownedRequests(map[string]string{people: "roots", prodConfigs: "source"})
		r := streams[prodConfigs]
		r.sendEvent("ADDED", inNamespace("prod", dynamicConfig("same", "3", "a")))
		replaced := indexedPerson("alex", "4", "a")
		replaced["metadata"].(object)["uid"] = "replacement"
		replaced["spec"].(object)["message"] = "must-not-patch"
		a.get("alex").ok(replaced)
		r.sendEvent("MODIFIED", inNamespace("prod", dynamicConfig("same", "5", "b")))
		a.ownedRequests(nil, x, y)
		r.sendEvent("ERROR", exchange{}.reject(410).response)
		close(r.done)
		a.expect("GET", prodConfigs, nil).ok(snapshot("new", inNamespace("prod", dynamicConfig("same", "6", "a"))).response)
		resumed := a.ownedRequests(map[string]string{prodConfigs: "new"}, x, y)[prodConfigs]
		stopManager(a, syscall.SIGTERM, streams[people], resumed)
	})
	for name, resource := range map[string]string{"cluster-as-namespaced": "Namespace,dev", "cluster-as-all": "Namespace,*", "namespaced-as-cluster": "ConfigMap,-"} {
		t.Run("scope-"+name, func(t *testing.T) {
			a := startRuntime(t, binary, "manager", devController+sharedFlags+" --map-from=dev-sync,v1,"+resource+",metadata.name,spec.name", false)
			a.discover(discovery, groupDiscovery, people)
			a.discover("/api/v1", coreDiscovery, people)
			a.finish(true)
		})
	}
	for name, extra := range map[string]string{
		"empty-scope": " --map-from=dev-sync,v1,ConfigMap,,metadata.name,spec.name",
		"bad-scope":   " --map-from=dev-sync,v1,ConfigMap,bad.ns,metadata.name,spec.name",
		"field":       " --map-from=dev-sync,v1,ConfigMap,prod,metadata..name,spec.name",
		"unknown":     " --map-from=unknown,v1,ConfigMap,prod,metadata.name,spec.name",
		"root":        " --map-from=dev-sync,lab.example/v1,Person,prod,metadata.name,spec.name",
		"same-kind":   mapProd + " --map-from=dev-sync,v1,ConfigMap,*,metadata.name,spec.name",
		"map":         mapConfigs + mapProd,
		"owns":        " --owns=dev-sync,v1,ConfigMap" + mapProd,
		"watch-value": mapProd + watchValueFlag,
		"cache-count": mapProd + " --cache-count=dev-sync,v1,ConfigMap,metadata.name,spec.name",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", devController+sharedFlags+extra, false).finish(true)
		})
	}
	for _, flags := range []string{" --watch", " --cache"} {
		t.Run("incomplete"+flags, func(t *testing.T) {
			startRuntime(t, binary, "manager", devController+flags+mapProd, false).finish(true)
		})
	}
}
