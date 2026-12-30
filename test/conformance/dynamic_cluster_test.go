package conformance

import (
	"net/url"
	"syscall"
	"testing"
)

func TestManagerDynamicCluster(t *testing.T) {
	binary := clientBinary(t)
	const (
		manager    = devController + sharedFlags
		discovery  = "/apis/lab.example/v1"
		selected   = "--controller=dev-sync,lab.example/v1,Person,dev+prod,message"
		source     = "dev-sync,v1,Namespace,"
		value      = " --watch-cluster-value=" + source + "spec.binding.keys,metadata.labels.team"
		count      = " --watch-cluster-count=" + source + "metadata.labels.team,spec.binding.keys"
		rbac       = "/apis/rbac.authorization.k8s.io/v1"
		roles      = rbac + "/clusterroles"
		roleSource = "rbac.authorization.k8s.io/v1,ClusterRole,"
	)
	ns := func(name, rv, team string) object {
		return object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": name, "uid": "ns-" + name, "resourceVersion": rv, "labels": object{"team": team}}}
	}
	page := func(rv string, items ...object) object {
		return object{"apiVersion": "v1", "kind": "NamespaceList", "metadata": object{"resourceVersion": rv}, "items": append([]object{}, items...)}
	}
	person := func(scope, rv string) object { return inNamespace(scope, indexedPerson("kai", rv, "site")) }
	for mode, registration := range map[string]string{"wildcard": allController, "selected": selected} {
		t.Run(mode+"-shared-by-name", func(t *testing.T) {
			a := startRuntime(t, binary, "manager", registration+sharedFlags+value, false)
			a.discover(discovery, groupDiscovery, allPeople)
			dev, prod := scopedPeople(a, "dev"), scopedPeople(a, "prod")
			var left, right request
			if mode == "selected" {
				dev.page("").ok(personList("dev"))
				prod.page("").ok(personList("prod"))
				w := a.scopedWatches(map[string]watchScope{"dev": {people, true}, "prod": {prodPeople, true}})
				left, right = w["dev"], w["prod"]
			} else {
				a.page("").ok(personList("all"))
				left = a.watch("all")
				right = left
			}
			// Nothing discovers the cluster dependency before the first
			// reference. Both roots have the same object name and target.
			left.sendEvent("ADDED", person("dev", "1"))
			a.discover("/api/v1", coreDiscovery, a.root)
			a.expect("GET", namespaces, nil).ok(page("snapshot", ns("site", "2", "blue")))
			p := person("dev", "3")
			stream := dynamicSynced(a, namespaces, "snapshot", p)
			dev.patch("kai", "3", object{key: "blue"}).ok(p)
			q := person("prod", "4")
			right.sendEvent("ADDED", q)
			prod.patch("kai", "4", object{key: "blue"}).ok(q)
			stream.sendEvent("MODIFIED", ns("site", "5", "green"))
			// Both keys get a live read, but the UID change makes the dev
			// result ineligible. Only the prod revision may be patched.
			seen := map[string]bool{}
			for range 2 {
				r := a.receive("GET", "subscribed root")
				path := r.URL.Path
				if r.Method != "GET" || seen[path] || (path != people+"/kai" && path != prodPeople+"/kai") {
					t.Fatalf("unexpected %s %s", r.Method, r.URL)
				}
				seen[path] = true
				a.checkRequest(r, nil)
				if path == people+"/kai" {
					replacement := person("dev", "6")
					replacement["metadata"].(object)["uid"] = "replacement"
					r.ok(replacement)
				} else {
					next := person("prod", "7")
					r.ok(next)
					prod.patch("kai", "7", object{key: "green"}).ok(next)
				}
			}
			// One subscriber leaving does not evict the other. The resumed
			// root watch proves the deletion was processed.
			left.sendEvent("DELETED", person("dev", "8"))
			close(left.done)
			if mode == "selected" {
				left = dev.watch("8")
			} else {
				left = a.watch("8")
				right = left
			}
			stream.sendEvent("DELETED", ns("site", "9", "green"))
			live := person("prod", "10")
			prod.get("kai").ok(live)
			prod.patch("kai", "10", nil).ok(live)
			right.sendEvent("DELETED", person("prod", "11"))
			disconnected(t, stream)
			if mode == "selected" {
				stopManager(a, syscall.SIGTERM, left, right)
			} else {
				stopManager(a, syscall.SIGTERM, left)
			}
		})
	}
	t.Run("cluster-count-and-relist", func(t *testing.T) {
		const flags = " --watch-cluster-count=cluster-sync," + roleSource + "metadata.labels.team,metadata.labels.team,slot:pin:name=metadata.name,enabled=yes"
		a := startRuntime(t, binary, "manager", clusterController+sharedFlags+flags, true)
		a.discover("/api/v1", coreDiscovery, namespaces)
		a.page("").ok(page("root"))
		root := a.watch("root")
		p := ns("site", "1", "blue")
		p["metadata"].(object)["labels"].(object)[label] = "true"
		root.sendEvent("ADDED", p)
		a.discover(rbac, rbacDiscovery, namespaces)
		role := func(name, team, enabled string) object {
			return object{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole", "metadata": object{"name": name, "resourceVersion": "2", "uid": "role-" + name, "labels": object{"team": team, "enabled": enabled}}}
		}
		list := func(rv string, objects ...object) {
			a.expect("GET", roles, nil).ok(object{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleList", "metadata": object{"resourceVersion": rv}, "items": objects})
		}
		// site matches both slots, and the disabled role matches neither
		// after filtering. Each eligible role contributes at most once.
		list("first", role("site", "blue", "yes"), role("other", "blue", "yes"), role("disabled", "blue", "no"))
		r := dynamicSyncedAt(a, namespaces+"/site", roles, "first", p)
		a.patch("site", "1", object{ownerKey: "2"}).ok(p)
		r.sendEvent("ERROR", exchange{}.reject(410).response)
		close(r.done)
		list("next", role("site", "red", "yes"))
		p["metadata"].(object)["resourceVersion"] = "3"
		next := dynamicSyncedAt(a, namespaces+"/site", roles, "next", p)
		a.patch("site", "3", object{ownerKey: "1"}).ok(p)
		stopManager(a, syscall.SIGTERM, root, next)
	})
	t.Run("projected-selectors", func(t *testing.T) {
		const flags = " --metadata-only=dev-sync,v1,Namespace --watch-label-selector=" + source + "stage=prod --watch-field-selector=" + source + "metadata.name!=old"
		a, root := startDynamic(t, binary, count+flags)
		p := indexedPerson("kai", "1", []string{"blue", "blue", "green"})
		root.sendEvent("ADDED", p)
		a.discover("/api/v1", coreDiscovery, people)
		q := url.Values{"labelSelector": {"stage=prod"}, "fieldSelector": {"metadata.name!=old"}}
		expectAccept(t, a.expect("GET", namespaces, q), acceptPartialList).ok(partialList("items", partialObject(ns("one", "2", "blue"))))
		q.Set("watch", "true")
		q.Set("resourceVersion", "items")
		q.Set("allowWatchBookmarks", "true")
		x, y := a.receive("GET", "watch or owner"), a.receive("GET", "watch or owner")
		if x.URL.Path == namespaces {
			x, y = y, x
		}
		if x.Method != "GET" || x.URL.Path != people+"/kai" || y.Method != "GET" || y.URL.Path != namespaces {
			t.Fatalf("unexpected %s and %s", x.URL, y.URL)
		}
		a.checkRequest(x, nil)
		a.checkRequest(y, q)
		expectAccept(t, y, acceptPartial)
		expectAccept(t, x, "application/json").ok(p)
		a.patch("kai", "1", object{key: "1"}).ok(p)
		y.sendEvent("ADDED", partialObject(ns("two", "3", "green")))
		live := indexedPerson("kai", "4", []string{"blue", "green"})
		a.get("kai").ok(live)
		a.patch("kai", "4", object{key: "2"}).ok(live)
		stopManager(a, syscall.SIGTERM, root, y)
	})
	t.Run("cancel-pending-list", func(t *testing.T) {
		a, r := startDynamic(t, binary, value)
		r.sendEvent("ADDED", indexedPerson("kai", "1", "site"))
		a.discover("/api/v1", coreDiscovery, people)
		held := a.expect("GET", namespaces, nil)
		stopManager(a, syscall.SIGTERM, r, held)
	})
	for mode, flag := range map[string]string{
		"namespaced-value": " --watch-cluster-value=dev-sync,v1,ConfigMap,spec.binding.keys,data.value",
		"namespaced-count": " --watch-cluster-count=dev-sync,v1,ConfigMap,metadata.name,spec.binding.keys",
		"implicit-cluster": " --watch-count=" + source + "metadata.name,spec.binding.keys",
		"bad-list":         value, "bad-watch": value,
	} {
		t.Run("reject-"+mode, func(t *testing.T) {
			a, root := startDynamic(t, binary, flag)
			p := indexedPerson("kai", "1", "site")
			root.sendEvent("ADDED", p)
			a.discover("/api/v1", coreDiscovery, people)
			foreign := inNamespace("dev", ns("site", "2", "blue"))
			switch mode {
			case "bad-list":
				a.expect("GET", namespaces, nil).ok(page("snapshot", foreign))
			case "bad-watch":
				a.expect("GET", namespaces, nil).ok(page("snapshot"))
				delete(p["metadata"].(object), "annotations")
				stream := dynamicSynced(a, namespaces, "snapshot", p)
				stream.sendEvent("ADDED", foreign)
				close(stream.done)
			}
			a.failed("dev-sync")
			disconnected(t, root)
		})
	}
	for name, flags := range map[string]string{
		"missing-share":         devController + informerFlags + value,
		"missing-watch":         devController + " --cache --share-informers" + count,
		"missing-cache":         devController + " --watch --share-informers" + value,
		"unknown":               ownerController + sharedFlags + value,
		"unregistered-filter":   manager + value + " --watch-label-selector=dev-sync,v1,ConfigMap,env=prod",
		"namespace-selector":    selected + sharedFlags + count + " --namespace-field-selector=" + source + "dev,metadata.name=site",
		"duplicate":             manager + value + value,
		"mixed":                 manager + value + count,
		"local":                 manager + count + watchValueFlag,
		"implicit-cluster-root": clusterController + sharedFlags + " --watch-count=cluster-sync," + roleSource + "metadata.name,metadata.name",
		"self":                  clusterController + sharedFlags + " --watch-cluster-value=cluster-sync,v1,Namespace,metadata.name,metadata.name",
		"map":                   manager + value + " --map-from=" + source + "-,metadata.name,spec.binding.keys",
		"owned":                 manager + count + " --owns=dev-sync,v1,Namespace",
		"short":                 manager + " --watch-cluster-value=" + source + "spec.binding.keys",
		"extra":                 manager + value + ",extra",
		"root-field":            manager + " --watch-cluster-value=" + source + "spec..binding,metadata.name",
		"event-field":           manager + " --watch-cluster-count=" + source + "metadata.[0],spec.binding.keys",
		"duplicate-label":       manager + count + ",team=ops,team=ops",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", flags, false).finish(true) })
	}
}
