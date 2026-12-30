package conformance

import (
	"strings"
	"syscall"
	"testing"
)

func TestManagerCallbackIndex(t *testing.T) {
	binary := clientBinary(t)
	const (
		flag    = " --index-controller-uid=dev-sync,apps/v1,Deployment"
		base    = devController + sharedFlags
		manager = base + flag
	)
	setup := func(t *testing.T, flags string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", flags, false)
		a.discover("/apis/lab.example/v1", groupDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.page("").ok(personList("roots"))
		return a
	}
	dep := func(name, rv string, p object) object { return ownedItem("Deployment", name, rv, controllerRef(p)) }
	streams := func(a *reconcileAPI) (request, request) {
		a.t.Helper()
		w := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps"})
		return w[people], w[deploymentPath]
	}
	t.Run("controller-uid", func(t *testing.T) {
		p := ownerRoot("kai")
		complete := controllerRef(p)
		complete["apiVersion"] = "lab.example/v1beta1"
		noncontroller := controllerRef(p)
		noncontroller["controller"] = false
		items := []object{
			dep("one", "1", p),
			ownedItem("Deployment", "older", "2", noncontroller, complete),
			ownedItem("Deployment", "ambiguous", "3", controllerRef(p), controllerRef(p)),
			ownedItem("Deployment", "observer", "4", noncontroller),
			dep("other", "5", ownerRoot("other")),
		}
		for _, field := range []string{"name", "apiVersion", "kind", "uid", "controller"} {
			r := controllerRef(p)
			delete(r, field)
			items = append(items, ownedItem("Deployment", "missing-"+strings.ToLower(field), "6", r))
		}
		a := setup(t, manager)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", items...))
		root, s := streams(a)
		noUID := ownerRoot("unidentified")
		delete(noUID["metadata"].(object), "uid")
		root.sendEvent("ADDED", noUID)
		root.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.patch("kai", "1", object{key: "2"}).ok(p)
		// Tombstones may lack the old owner's fields. The previous index entry
		// must still trigger the associated root and disappear from the count.
		s.sendEvent("DELETED", ownedItem("Deployment", "one", "7"))
		a.get("kai").ok(p)
		a.patch("kai", "1", object{key: "1"}).ok(p)
		s.sendEvent("ERROR", exchange{}.reject(410).response)
		close(s.done)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "fresh"))
		next := dynamicSynced(a, deploymentPath, "fresh", p)
		a.patch("kai", "1", object{key: "0"}).ok(p)
		stopManager(a, syscall.SIGTERM, root, next)
	})
	t.Run("move", func(t *testing.T) {
		a := setup(t, manager)
		alex, blair := ownerRoot("alex"), ownerRoot("blair")
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", dep("web", "2", alex)))
		root, s := streams(a)
		root.sendEvent("ADDED", alex)
		a.get("alex").ok(alex)
		a.patch("alex", "1", object{key: "1"}).ok(alex)
		root.sendEvent("ADDED", blair)
		a.patch("blair", "1", object{key: "0"}).ok(blair)
		s.sendEvent("MODIFIED", dep("web", "3", blair))
		want := map[string]string{"alex": "0", "blair": "1"}
		for len(want) > 0 {
			r := a.receive("GET", "old or new owner")
			name := strings.TrimPrefix(r.URL.Path, people+"/")
			if r.Method != "GET" || want[name] == "" {
				t.Fatalf("unexpected %s %s", r.Method, r.URL)
			}
			a.checkRequest(r, nil)
			r.ok(ownerRoot(name))
			a.patch(name, "1", object{key: want[name]}).ok(ownerRoot(name))
			delete(want, name)
		}
		stopManager(a, syscall.SIGTERM, root, s)
	})
	t.Run("projection-and-filter", func(t *testing.T) {
		a := setup(t, manager+" --cache-selector=dev-sync,team=blue --metadata-only=dev-sync,apps/v1,Deployment")
		p := ownerRoot("kai")
		child := func(rv, team string) object {
			d := partialObject(dep("web", rv, p))
			d["metadata"].(object)["labels"] = object{"team": team}
			return d
		}
		expectAccept(t, a.expect("GET", deploymentPath, nil), acceptPartialList).ok(partialList("deps", child("2", "blue")))
		root, s := streams(a)
		expectAccept(t, s, acceptPartial)
		root.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.patch("kai", "1", object{key: "1"}).ok(p)
		s.sendEvent("MODIFIED", child("3", "red"))
		a.get("kai").ok(p)
		a.patch("kai", "1", object{key: "0"}).ok(p)
		stopManager(a, syscall.SIGTERM, root, s)
	})

	t.Run("one-feed-distinct-indexes", func(t *testing.T) {
		args := manager + " " + ownerController + " --cache-count=owners,apps/v1,Deployment,spec.source.keys,spec.binding.keys"
		a := startRuntime(t, binary, "manager", args, false)
		for range 2 {
			a.discover("/apis/lab.example/v1", groupDiscovery, people)
			a.discover("/apis/apps/v1", appsDiscovery, people)
		}
		p := indexedPerson("kai", "1", "direct")
		a.page("").ok(personList("roots"))
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", dep("controlled", "2", p), indexedDeployment("first", "3", "direct"), indexedDeployment("second", "4", "direct")))
		root, s := streams(a)
		root.sendEvent("ADDED", p)
		first, second := a.get("kai"), a.get("kai")
		first.ok(p)
		second.ok(p)
		want := map[string]string{key: "1", ownerKey: "2"}
		for len(want) > 0 {
			r := a.expect("PATCH", people+"/kai", nil)
			body := readPatch(t, r.Request)
			meta, _ := body["metadata"].(object)
			annotations, _ := meta["annotations"].(object)
			if len(body) != 1 || len(meta) != 2 || meta["resourceVersion"] != "1" || len(annotations) != 1 {
				t.Fatalf("unexpected patch %v", body)
			}
			for k, v := range annotations {
				if want[k] == "" || want[k] != v {
					t.Fatalf("unexpected count %s=%v (remaining %v)", k, v, want)
				}
				delete(want, k)
			}
			r.ok(p)
		}
		stopManager(a, syscall.SIGTERM, root, s)
	})
	t.Run("namespace-boundary", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", allController+sharedFlags+flag, false)
		a.discover("/apis/lab.example/v1", groupDiscovery, allPeople)
		a.discover("/apis/apps/v1", appsDiscovery, allPeople)
		p := inNamespace("dev", ownerRoot("kai"))
		a.page("").ok(personList("roots"))
		a.expect("GET", allDeployments, nil).ok(ownedList("Deployment", "deps", inNamespace("prod", dep("other", "2", p))))
		w := a.scopedWatches(map[string]watchScope{"roots": {allPeople, true}, "deps": {allDeployments, false}})
		w["roots"].sendEvent("ADDED", p)
		b := scopedPeople(a, "dev")
		b.patch("kai", "1", object{key: "0"}).ok(p)
		w["deps"].sendEvent("ADDED", dep("local", "3", p))
		b.get("kai").ok(p)
		b.patch("kai", "1", object{key: "1"}).ok(p)
		stopManager(a, syscall.SIGTERM, w["roots"], w["deps"])
	})
	for name, flags := range map[string]string{
		"unshared":     devController + informerFlags + flag,
		"uncached":     devController + " --watch --share-informers" + flag,
		"one-shot":     devController + " --cache --share-informers" + flag,
		"duplicate":    manager + flag,
		"unknown":      ownerController + sharedFlags + flag,
		"extra":        manager + ",field",
		"short":        base + " --index-controller-uid=dev-sync,apps/v1",
		"root":         base + " --index-controller-uid=dev-sync,lab.example/v1,Person",
		"mapped":       manager + mapDeployment,
		"owned":        manager + " " + ownsDeployment,
		"other-policy": manager + watchValueFlag,
		"cluster":      clusterController + sharedFlags + " --index-controller-uid=cluster-sync,apps/v1,Deployment",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", flags, false).finish(true) })
	}
}
