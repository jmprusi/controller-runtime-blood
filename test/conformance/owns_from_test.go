package conformance

import (
	"strings"
	"syscall"
	"testing"
)

func TestManagerOwnsFrom(t *testing.T) {
	binary := clientBinary(t)
	const (
		owner          = " --owns-from=cluster-sync,"
		deploy         = owner + "apps/v1,Deployment,dev+prod"
		sets           = owner + "apps/v1,ReplicaSet,dev+prod"
		sibling        = owner + "rbac.authorization.k8s.io/v1,ClusterRole,-,v1,Namespace"
		rolePath       = "/apis/rbac.authorization.k8s.io/v1/clusterroles"
		roleVersion    = "rbac.authorization.k8s.io/v1"
		roleDiscovery  = "/apis/" + roleVersion
		namespacePath  = "/api/v1"
		discovery      = "/apis/lab.example/v1"
		deployed       = "/apis/apps/v1"
		prodDeployment = deployed + "/namespaces/prod/deployments"
		prodSet        = deployed + "/namespaces/prod/replicasets"
		local          = " --owns-from=dev-sync,v1,ConfigMap,"
	)
	ns := func(name string) object {
		return object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": name, "uid": "ns-" + name, "resourceVersion": "1", "labels": object{label: "true"}}}
	}
	left, right := ns("left"), ns("right")
	start := func(t *testing.T, flags string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", clusterController+flags, false)
		a.discover(namespacePath, coreDiscovery, namespaces)
		return a
	}
	roots := func(a *reconcileAPI) {
		a.t.Helper()
		a.page("").ok(object{"apiVersion": "v1", "kind": "NamespaceList", "metadata": object{"resourceVersion": "parents"}, "items": []object{left, right}})
	}
	t.Run("cluster-selected-siblings", func(t *testing.T) {
		a := start(t, sharedFlags+deploy+sets+sibling+" --owner-version=cluster-sync,apps/v1,Deployment,apps/v1beta1")
		a.discover(deployed, appsDiscovery, namespaces)
		a.discover(deployed, appsDiscovery, namespaces)
		a.discover(roleDiscovery, rbacDiscovery, namespaces)
		a.discover(deployed+"beta1", strings.Replace(appsDiscovery, "apps/v1", "apps/v1beta1", 1), namespaces)
		roots(a)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "dev"))
		a.expect("GET", prodDeployment, nil).ok(ownedList("Deployment", "prod"))
		a.expect("GET", replicaSetPath, nil).ok(ownedList("ReplicaSet", "dev-rs"))
		a.expect("GET", prodSet, nil).ok(ownedList("ReplicaSet", "prod-rs"))
		a.expect("GET", rolePath, nil).ok(object{"apiVersion": roleVersion, "kind": "ClusterRoleList", "metadata": object{"resourceVersion": "roles"}, "items": []object{}})
		w := a.scopedWatches(map[string]watchScope{"parents": {namespaces, true}, "dev": {deploymentPath, false}, "prod": {prodDeployment, false}, "dev-rs": {replicaSetPath, false}, "prod-rs": {prodSet, false}, "roles": {rolePath, false}})
		// Equal names are valid at every depth. A grandchild must resolve its
		// parent in the child's namespace before crossing to a cluster owner.
		deployments := map[string]object{}
		for _, row := range []struct {
			scope, target string
			parent        object
		}{{"dev", "left", left}, {"prod", "right", right}} {
			d := inNamespace(row.scope, ownedItem("Deployment", "web", "2", controllerRef(row.parent)))
			deployments[row.scope] = d
			w[row.scope].sendEvent("ADDED", d)
			a.get(row.target).ok(row.parent)
		}
		rs := func(scope, rv string, d object) object {
			ref := controllerRef(d)
			ref["apiVersion"] = "apps/v1beta1"
			return inNamespace(scope, ownedItem("ReplicaSet", "web", rv, ref))
		}
		w["dev-rs"].sendEvent("ADDED", rs("dev", "3", deployments["prod"]))
		close(w["dev-rs"].done)
		w["dev-rs"] = a.scopedWatches(map[string]watchScope{"3": {replicaSetPath, false}})["3"]
		w["dev-rs"].sendEvent("MODIFIED", rs("dev", "4", deployments["dev"]))
		a.get("left").ok(left)
		w["prod-rs"].sendEvent("ADDED", rs("prod", "5", deployments["prod"]))
		a.get("right").ok(right)
		role := object{"apiVersion": roleVersion, "kind": "ClusterRole", "metadata": object{"name": "web", "uid": "role", "resourceVersion": "6", "ownerReferences": []object{controllerRef(left)}}}
		w["roles"].sendEvent("ADDED", role)
		a.get("left").ok(left)
		w["prod-rs"].sendEvent("DELETED", rs("prod", "7", deployments["prod"]))
		a.get("right").ok(right)
		stopManager(a, syscall.SIGTERM, w["parents"], w["dev"], w["prod"], w["dev-rs"], w["prod-rs"], w["roles"])
	})
	t.Run("cluster-unshared-all", func(t *testing.T) {
		a := start(t, informerFlags+owner+"v1,ConfigMap,*")
		a.discover(namespacePath, coreDiscovery, namespaces)
		roots(a)
		a.expect("GET", allConfigs, nil).ok(snapshot("items").response)
		w := a.scopedWatches(map[string]watchScope{"parents": {namespaces, true}, "items": {allConfigs, false}})
		cm := func(scope, rv string, parent object) object {
			obj := inNamespace(scope, indexedConfig("site", rv))
			obj["metadata"].(object)["ownerReferences"] = []object{controllerRef(parent)}
			return obj
		}
		stale := ns("left")
		stale["metadata"].(object)["uid"] = "other"
		w["items"].sendEvent("ADDED", cm("dev", "2", stale))
		w["items"].sendEvent("ADDED", cm("prod", "3", right))
		a.get("right").ok(right)
		w["items"].sendEvent("MODIFIED", cm("dev", "4", left))
		a.get("left").ok(left)
		stopManager(a, syscall.SIGTERM, w["parents"], w["items"])
	})
	t.Run("narrower-child", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", allController+sharedFlags+local+"dev", false)
		a.discover(discovery, groupDiscovery, allPeople)
		a.discover(namespacePath, coreDiscovery, allPeople)
		dev, prod := inNamespace("dev", ownerRoot("kai")), inNamespace("prod", ownerRoot("kai"))
		a.page("").ok(personList("parents", dev, prod))
		a.expect("GET", configsPath, nil).ok(snapshot("items").response)
		w := a.scopedWatches(map[string]watchScope{"parents": {allPeople, true}, "items": {configsPath, false}})
		item := indexedConfig("site", "2")
		item["metadata"].(object)["ownerReferences"] = []object{controllerRef(dev)}
		w["items"].sendEvent("ADDED", item)
		scopedPeople(a, "dev").get("kai").ok(dev)
		stopManager(a, syscall.SIGTERM, w["parents"], w["items"])
	})
	for name, kind := range map[string]string{"namespaced-as-cluster": "ConfigMap,-", "cluster-as-namespaced": "Namespace,dev"} {
		t.Run("scope-"+name, func(t *testing.T) {
			a := startRuntime(t, binary, "manager", "--controller=cluster-sync,rbac.authorization.k8s.io/v1,ClusterRole,-,message"+sharedFlags+owner+"v1,"+kind, false)
			a.discover(roleDiscovery, rbacDiscovery, rolePath)
			a.discover(namespacePath, coreDiscovery, rolePath)
			a.finish(true)
		})
	}
	c := clusterController + sharedFlags
	d := devController + sharedFlags
	for name, args := range map[string]string{
		"wrong-namespace": d + local + "prod", "cluster-child": d + local + "-", "all": d + local + "*",
		"wide-child": d + local + "dev+prod", "scope-escape": c + deploy + owner + "v1,ConfigMap,qa",
		"wide-grandchild": c + deploy + owner + "v1,ConfigMap,*", "cluster-grandchild": c + deploy + owner + "v1,ConfigMap,-",
		"duplicate": c + deploy + deploy, "duplicate-map": d + mapConfigs + local + "dev",
		"duplicate-owned": d + " --owns=dev-sync,v1,ConfigMap" + local + "dev",
		"cycle":           c + deploy + owner + "v1,Namespace,-", "parent": c + sibling + ",extra",
		"future-parent": c + owner + "v1,ConfigMap,dev,apps/v1,Deployment" + deploy,
		"unshared":      clusterController + informerFlags + deploy,
		"empty":         d + local, "malformed": c + owner + "v1,ConfigMap,dev.ns",
		"unknown": c + local + "dev", "no-watch": clusterController + " --cache" + owner + "v1,ConfigMap,dev",
		"no-cache": clusterController + " --watch" + owner + "v1,ConfigMap,dev",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", args, false).finish(true) })
	}
}
