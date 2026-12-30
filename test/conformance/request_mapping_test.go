package conformance

import (
	"fmt"
	"strings"
	"syscall"
	"testing"
)

func TestRequestMapping(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope       = personVersion + " Person dev"
		discovery   = "/apis/lab.example/v1"
		configs     = " --map-request=v1,ConfigMap,data.value"
		deployments = " --map-request=apps/v1,Deployment,spec.source.keys[*].name"
		watching    = scope + " --watch" + configs
	)
	start := func(t *testing.T, flags string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "requests", watching+flags, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		return a
	}
	// Map directly to keys. None of the live targets are in the initial
	// root cache, and the selector and predicate apply only to root events.
	t.Run("initial-update-delete", func(t *testing.T) {
		a := start(t, " --selector="+label+"=true --event-filter=generation")
		a.page("").ok(personList("root"))
		seed := dynamicConfig("link", "1", "outside")
		delete(seed["metadata"].(object), "uid")
		a.expect("GET", configsPath, nil).ok(snapshot("items", seed).response)
		outside := ownerRoot("outside")
		delete(outside["metadata"].(object), "labels")
		streams := a.ownedRequests(map[string]string{people: "root", configsPath: "items"}, outside)
		s := streams[configsPath]
		s.sendEvent("MODIFIED", dynamicConfig("link", "1", "ignored"))
		s.sendEvent("MODIFIED", dynamicConfig("link", "2", "absent"))
		a.ownedRequests(nil, outside, ownerRoot("absent"))
		s.sendEvent("MODIFIED", dynamicConfig("link", "3", "absent"))
		a.get("absent").reject(404)
		stale := dynamicConfig("link", "4", "obsolete")
		stale["metadata"].(object)["uid"] = "old-uid"
		s.sendEvent("DELETED", stale)
		// A sparse tombstone uses the cached source. An unknown tombstone
		// still carries enough information to enqueue its supplied key.
		s.sendEvent("DELETED", indexedConfig("link", "5"))
		a.get("absent").reject(404)
		s.sendEvent("DELETED", dynamicConfig("unseen", "6", "unknown"))
		a.get("unknown").reject(404)
		stopManager(a, syscall.SIGTERM, streams[people], s)
	})
	t.Run("relist-diff", func(t *testing.T) {
		a := start(t, "")
		a.expect("GET", people, nil).ok(personList("root"))
		a.expect("GET", configsPath, nil).ok(snapshot("items").response)
		w := a.scopedWatches(map[string]watchScope{"root": {people, false}, "items": {configsPath, false}})
		s := w["items"]
		for _, name := range []string{"removed", "changed", "stable"} {
			s.sendEvent("ADDED", dynamicConfig(name, "1", name))
			a.get(name).reject(404)
		}
		s.sendEvent("ERROR", exchange{}.reject(410).response)
		close(s.done)
		a.expect("GET", configsPath, nil).ok(snapshot("fresh", dynamicConfig("stable", "1", "stable"),
			dynamicConfig("changed", "2", "new"), dynamicConfig("added", "3", "added")).response)
		next := a.ownedRequests(map[string]string{configsPath: "fresh"}, ownerRoot("removed"), ownerRoot("changed"), ownerRoot("new"), ownerRoot("added"))[configsPath]
		next.sendEvent("DELETED", indexedConfig("changed", "4"))
		a.get("new").reject(404)
		stopManager(a, syscall.SIGTERM, w["root"], next)
	})
	t.Run("multiple-sources-coalesce", func(t *testing.T) {
		a := start(t, deployments+" --workers=2 --metadata-only")
		a.discover("/apis/apps/v1", appsDiscovery, people)
		expectAccept(t, a.expect("GET", people, nil), acceptPartialList).ok(partialList("root"))
		expectAccept(t, a.expect("GET", configsPath, nil), "application/json").ok(snapshot("items").response)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps"))
		w := a.scopedWatches(map[string]watchScope{"root": {people, false}, "items": {configsPath, false}, "deps": {deploymentPath, false}})
		expectAccept(t, w["root"], acceptPartial)
		s := expectAccept(t, w["items"], "application/json")
		s.sendEvent("ADDED", dynamicConfig("first", "1", "kai"))
		held := expectAccept(t, a.get("kai"), acceptPartial)
		d := w["deps"]
		for _, rv := range []string{"2", "3", "4"} {
			d.sendEvent("MODIFIED", indexedDeployment("fanout", rv, []object{{"name": "kai"}, {"name": "kai"}}))
		}
		// The resumed stream proves the full burst was consumed before
		// freeing the first worker. No parallel GET for the same key.
		close(d.done)
		d = a.scopedWatches(map[string]watchScope{"4": {deploymentPath, false}})["4"]
		held.reject(404)
		expectAccept(t, a.get("kai"), acceptPartial).reject(404)
		d.sendEvent("ADDED", indexedDeployment("many", "5", []object{
			{"name": []any{"", nil, "../other", "qa/name", "%2f", "..", "a?b", "alpha", "alpha"}},
			{"name": false}, {"name": "beta"}, {"other": "ignore"},
		}))
		pending := map[string]bool{people + "/alpha": true, people + "/beta": true}
		for len(pending) > 0 {
			r := a.receive("GET", "mapped key")
			if r.Method != "GET" || !pending[r.URL.Path] {
				t.Fatalf("unexpected %s %s", r.Method, r.URL)
			}
			a.checkRequest(r, nil)
			delete(pending, r.URL.Path)
			expectAccept(t, r, acceptPartial).reject(404)
		}
		stopManager(a, syscall.SIGTERM, w["root"], s, d)
	})
	for mode, ns := range map[string]string{"selected": "dev+prod", "wildcard": "*"} {
		t.Run(mode, func(t *testing.T) {
			a := startRuntime(t, binary, "requests", personVersion+" Person "+ns+" --watch --workers=2"+configs, true)
			a.discover(discovery, groupDiscovery, people)
			a.discover("/api/v1", coreDiscovery, people)
			paths := map[string]watchScope{}
			for _, name := range strings.Split(ns, "+") {
				path := scopedPeople(a, name).root
				if name == "*" {
					path = allPeople
				}
				a.expect("GET", path, nil).ok(personList(name))
				paths[name] = watchScope{path, false}
			}
			for _, name := range strings.Split(ns, "+") {
				path := "/api/v1/namespaces/" + name + "/configmaps"
				if name == "*" {
					path = allConfigs
				}
				a.expect("GET", path, nil).ok(snapshot("links-" + name).response)
				paths["links-"+name] = watchScope{path, false}
			}
			w := a.scopedWatches(paths)
			var held []request
			for _, name := range []string{"dev", "prod"} {
				source := name
				if ns == "*" {
					source = ns
				}
				w["links-"+source].sendEvent("ADDED", inNamespace(name, dynamicConfig("same", name, "kai")))
				held = append(held, scopedPeople(a, name).get("kai"))
			}
			for _, r := range w {
				held = append(held, r)
			}
			stopManager(a, syscall.SIGTERM, held...)
		})
	}
	t.Run("cluster", func(t *testing.T) {
		const roles = "/apis/rbac.authorization.k8s.io/v1/clusterroles"
		a := startRuntime(t, binary, "requests", "v1 Namespace - --watch --map-request=rbac.authorization.k8s.io/v1,ClusterRole,metadata.name", false)
		a.discover("/api/v1", coreDiscovery, namespaces)
		a.discover("/apis/rbac.authorization.k8s.io/v1", rbacDiscovery, namespaces)
		a.expect("GET", namespaces, nil).ok(object{"apiVersion": "v1", "kind": "NamespaceList", "metadata": object{"resourceVersion": "root"}, "items": []object{}})
		a.expect("GET", roles, nil).ok(object{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleList", "metadata": object{"resourceVersion": "roles"}, "items": []object{}})
		w := a.scopedWatches(map[string]watchScope{"root": {namespaces, false}, "roles": {roles, false}})
		w["roles"].sendEvent("ADDED", object{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole", "metadata": object{"name": "dev", "resourceVersion": "1"}})
		a.get("dev").reject(404)
		stopManager(a, syscall.SIGTERM, w["root"], w["roles"])
	})
	t.Run("wrong-source-namespace", func(t *testing.T) {
		a := start(t, "")
		a.expect("GET", people, nil).ok(personList("root"))
		a.expect("GET", configsPath, nil).ok(snapshot("items", inNamespace("prod", dynamicConfig("link", "1", "kai"))).response)
		a.finish(true)
	})
	t.Run("cluster-source-for-namespaced-root", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", scope+" --watch --map-request=v1,Namespace,metadata.name", false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		a.finish(true)
	})
	t.Run("namespaced-source-for-cluster-root", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", "v1 Namespace - --watch"+configs, false)
		a.discover("/api/v1", coreDiscovery, namespaces)
		a.discover("/api/v1", coreDiscovery, namespaces)
		a.finish(true)
	})
	over := scope + " --watch"
	for i := range 64 {
		over += fmt.Sprintf(" --map-request=v1,Kind%d,metadata.name", i)
	}
	for name, args := range map[string]string{
		"one-shot": scope + configs, "duplicate": watching + configs, "repeat-kind": watching + " --map-request=v1,ConfigMap,metadata.name",
		"self":          scope + " --watch --map-request=lab.example/v1,Person,spec.name",
		"watch-overlap": watching + " --watch-dependency=v1,ConfigMap,site",
		"bad-path":      watching + "..x", "bad-kind": scope + " --watch --map-request=v1,Config/Map,data.value",
		"bad-version":  scope + " --watch --map-request=a/b/c,ConfigMap,data.value",
		"missing-path": scope + " --watch --map-request=v1,ConfigMap",
		"extra":        watching + ",unexpected", "too-many": over,
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "requests", args, false).finish(true) })
	}
}
