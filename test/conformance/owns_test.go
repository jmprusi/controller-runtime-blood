package conformance

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"testing"
)

const (
	ownsDeployment = "--owns=dev-sync,apps/v1,Deployment"
	ownsReplicaSet = "--owns=dev-sync,apps/v1,ReplicaSet"
	ownedManager   = devController + " --watch --cache " + ownsDeployment
	deploymentPath = "/apis/apps/v1/namespaces/dev/deployments"
	replicaSetPath = "/apis/apps/v1/namespaces/dev/replicasets"
	appsDiscovery  = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"apps/v1","resources":[
		{"name":"deployments","kind":"Deployment","namespaced":true},
		{"name":"replicasets","kind":"ReplicaSet","namespaced":true}
	]}`
)

func ownerRoot(name string) object {
	p := personObject(name, "1", object{"message": "current"}, object{key: "current"})
	p["metadata"].(object)["uid"] = "person-" + name
	return p
}

func controllerRef(owner object) object {
	meta := owner["metadata"].(object)
	return object{"apiVersion": owner["apiVersion"], "kind": owner["kind"], "name": meta["name"], "uid": meta["uid"], "controller": true}
}

// Children carry no opt-in label. Only the root is selected and reconciled.
func ownedItem(kind, name, rv string, refs ...object) object {
	meta := object{"name": name, "namespace": "dev", "uid": kind + "-" + name, "resourceVersion": rv}
	if len(refs) > 0 {
		meta["ownerReferences"] = refs
	}
	return object{"apiVersion": "apps/v1", "kind": kind, "metadata": meta}
}

func ownedList(kind, rv string, items ...object) object {
	page := snapshot(rv, items...).response
	page["apiVersion"], page["kind"] = "apps/v1", kind+"List"
	return page
}

// Watch connections and GETs triggered by a relist may arrive in any order.
// Every expected path must occur once, with its own cursor and selector.
func (a *reconcileAPI) ownedRequests(watches map[string]string, owners ...object) map[string]request {
	a.t.Helper()
	reads := map[string]object{}
	for _, owner := range owners {
		reads[people+"/"+owner["metadata"].(object)["name"].(string)] = owner
	}
	streams := map[string]request{}
	for len(reads) > 0 || len(streams) < len(watches) {
		r := a.receive("GET", "owned resource or parent")
		path := r.URL.Path
		if r.Method != "GET" {
			a.t.Fatalf("unexpected %s %s", r.Method, r.URL)
		}
		if parent, ok := reads[path]; ok {
			a.checkRequest(r, nil)
			r.ok(parent)
			delete(reads, path)
			continue
		}
		rv, ok := watches[path]
		if !ok || streams[path].Request != nil {
			a.t.Fatalf("unexpected watch %s", r.URL)
		}
		query := url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {rv}}
		if path == people {
			query.Set("labelSelector", label+"=true")
		}
		a.checkRequest(r, query)
		r.ResponseWriter.(http.Flusher).Flush()
		streams[path] = r
	}
	return streams
}

func TestManagerOwns(t *testing.T) {
	binary := clientBinary(t)
	const discovery = "/apis/lab.example/v1"
	alex, blair := ownerRoot("alex"), ownerRoot("blair")
	deploy := func(name, rv string, root object) object {
		return ownedItem("Deployment", name, rv, controllerRef(root))
	}
	start := func(t *testing.T, deep bool, roots ...object) *reconcileAPI {
		flags := ownedManager
		if deep {
			flags += " " + ownsReplicaSet
		}
		a := startRuntime(t, binary, "manager", flags, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		if deep {
			a.discover("/apis/apps/v1", appsDiscovery, people)
		}
		a.page("").ok(personList("root", roots...))
		return a
	}
	direct := func(t *testing.T, roots ...object) (*reconcileAPI, map[string]request) {
		a := start(t, false, roots...)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deploy"))
		return a, a.ownedRequests(map[string]string{people: "root", deploymentPath: "deploy"})
	}
	t.Run("initial-children", func(t *testing.T) {
		a := start(t, false, alex)
		page := ownedList("Deployment", "deploy", deploy("first", "1", alex))
		page["metadata"].(object)["continue"] = "p+/="
		a.expect("GET", deploymentPath, nil).ok(page)
		a.expect("GET", deploymentPath, url.Values{"continue": {"p+/="}}).ok(ownedList("Deployment", "deploy", deploy("second", "2", alex)))
		// Two children of one converged cached root coalesce to a single live read.
		a.get("alex").ok(alex)
		streams := a.ownedRequests(map[string]string{people: "root", deploymentPath: "deploy"})
		stopManager(a, syscall.SIGTERM, streams[people], streams[deploymentPath])
	})
	t.Run("late-root", func(t *testing.T) {
		a := start(t, false)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deploy", deploy("web", "2", alex)))
		streams := a.ownedRequests(map[string]string{people: "root", deploymentPath: "deploy"})
		// A converged root would not independently trigger reconciliation.
		streams[people].sendEvent("ADDED", alex)
		a.get("alex").ok(alex)
		stopManager(a, syscall.SIGTERM, streams[people], streams[deploymentPath])
	})
	t.Run("overlapping-relist", func(t *testing.T) {
		a, addr := probedManager(t, binary, ownedManager)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.page("").ok(personList("root"))
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deploy"))
		streams := a.ownedRequests(map[string]string{people: "root", deploymentPath: "deploy"})
		checkProbe(t, addr, "GET", "/readyz", 200)
		expire := func(r request) {
			r.sendEvent("ERROR", exchange{}.reject(410).response)
			close(r.done)
		}
		expire(streams[people])
		roots := a.page("")
		expire(streams[deploymentPath])
		children := a.expect("GET", deploymentPath, nil)
		checkProbe(t, addr, "GET", "/readyz", 503)
		roots.ok(personList("new-root"))
		resumed := a.ownedRequests(map[string]string{people: "new-root"})[people]
		// A worker request proves the dispatcher has applied the first relist.
		drift := ownerRoot("alex")
		delete(drift["metadata"].(object), "annotations")
		resumed.sendEvent("ADDED", drift)
		a.patch("alex", "1", object{key: "current"}).ok(alex)
		checkProbe(t, addr, "GET", "/readyz", 503)
		children.ok(ownedList("Deployment", "new-deploy"))
		child := a.ownedRequests(map[string]string{deploymentPath: "new-deploy"})[deploymentPath]
		child.sendEvent("ADDED", deploy("web", "3", alex))
		a.get("alex").ok(alex)
		checkProbe(t, addr, "GET", "/readyz", 200)
		stopManager(a, syscall.SIGTERM, resumed, child)
	})
	t.Run("repair-retry", func(t *testing.T) {
		a, streams := direct(t, alex)
		streams[deploymentPath].sendEvent("ADDED", deploy("web", "2", alex))
		live := ownerRoot("alex")
		live["spec"] = object{"message": "from live GET"}
		live["metadata"].(object)["resourceVersion"] = "3"
		a.get("alex").ok(live)
		a.patch("alex", "3", object{key: "from live GET"}).reject(409)
		live["metadata"].(object)["resourceVersion"] = "4"
		live["spec"] = object{"message": "newer"}
		a.get("alex").ok(live)
		a.patch("alex", "4", object{key: "newer"}).ok(live)
		stopManager(a, syscall.SIGTERM, streams[people], streams[deploymentPath])
	})
	t.Run("replacement-during-owner-read", func(t *testing.T) {
		a, streams := direct(t, alex)
		// A bookmark followed by EOF acknowledges consumption of all earlier
		// events on this stream before the next stage of the race.
		resume := func(path, version, kind, cursor string) {
			r := streams[path]
			r.sendEvent("BOOKMARK", object{"apiVersion": version, "kind": kind, "metadata": object{"resourceVersion": cursor}})
			close(r.done)
			streams[path] = a.ownedRequests(map[string]string{path: cursor})[path]
		}
		streams[deploymentPath].sendEvent("ADDED", deploy("web", "2", alex))
		held := a.get("alex")
		streams[deploymentPath].sendEvent("MODIFIED", deploy("web", "3", alex))
		resume(deploymentPath, "apps/v1", "Deployment", "child-synced")

		replacement := personObject("alex", "5", object{"message": "replacement"}, nil)
		replacement["metadata"].(object)["uid"] = "new-uid"
		streams[people].sendEvent("MODIFIED", replacement)
		resume(people, personVersion, "Person", "root-synced")

		// The outstanding GET belongs to the old UID. Its stale result must
		// neither be written nor suppress the replacement's own cached repair.
		stale := personObject("alex", "4", object{"message": "stale GET"}, nil)
		stale["metadata"].(object)["uid"] = "new-uid"
		held.ok(stale)
		a.patch("alex", "5", object{key: "replacement"}).ok(replacement)
		stopManager(a, syscall.SIGTERM, streams[people], streams[deploymentPath])
	})
	t.Run("reparent-and-delete", func(t *testing.T) {
		a, streams := direct(t, alex, blair)
		child := streams[deploymentPath]
		child.sendEvent("ADDED", deploy("web", "2", alex))
		a.get("alex").ok(alex)
		child.sendEvent("MODIFIED", deploy("web", "3", blair))
		a.ownedRequests(nil, alex, blair)
		// The cached edge must survive even if the tombstone has no references.
		child.sendEvent("DELETED", ownedItem("Deployment", "web", "4"))
		a.get("blair").ok(blair)
		stopManager(a, syscall.SIGTERM, streams[people], child)
	})
	t.Run("multi-hop", func(t *testing.T) {
		a := start(t, true, alex, blair)
		web := deploy("web", "2", alex)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deploy", web))
		a.expect("GET", replicaSetPath, nil).ok(ownedList("ReplicaSet", "rs"))
		a.get("alex").ok(alex)
		streams := a.ownedRequests(map[string]string{people: "root", deploymentPath: "deploy", replicaSetPath: "rs"})
		leaf := streams[replicaSetPath]
		leaf.sendEvent("ADDED", ownedItem("ReplicaSet", "old", "3", controllerRef(deploy("missing", "1", alex))))
		wrong := controllerRef(web)
		wrong["uid"] = "old-deployment"
		leaf.sendEvent("ADDED", ownedItem("ReplicaSet", "stale", "4", wrong))
		close(leaf.done)
		leaf = a.ownedRequests(map[string]string{replicaSetPath: "4"})[replicaSetPath]
		leaf.sendEvent("ADDED", ownedItem("ReplicaSet", "new", "5", controllerRef(web)))
		a.get("alex").ok(alex)
		streams[deploymentPath].sendEvent("MODIFIED", deploy("web", "6", blair))
		a.ownedRequests(nil, alex, blair)
		leaf.sendEvent("MODIFIED", ownedItem("ReplicaSet", "new", "7", controllerRef(web)))
		a.get("blair").ok(blair)
		stopManager(a, syscall.SIGTERM, streams[people], streams[deploymentPath], leaf)
	})
	t.Run("ignore-unrelated", func(t *testing.T) {
		disabled, deleting := ownerRoot("disabled"), ownerRoot("deleting")
		delete(disabled["metadata"].(object), "labels")
		deleting["metadata"].(object)["deletionTimestamp"] = "2026-01-02T03:04:05Z"
		a, streams := direct(t, alex, blair, disabled, deleting)
		child := streams[deploymentPath]
		for field, value := range (object{"apiVersion": "wrong/v1", "kind": "Other", "name": "unknown", "uid": "old", "controller": false}) {
			ref := controllerRef(alex)
			ref[field] = value
			child.sendEvent("ADDED", ownedItem("Deployment", strings.ToLower(field), "1", ref))
		}
		child.sendEvent("ADDED", ownedItem("Deployment", "incomplete", "2", object{"controller": true, "name": "alex"}))
		child.sendEvent("ADDED", ownedItem("Deployment", "ambiguous", "3", controllerRef(alex), controllerRef(blair)))
		child.sendEvent("ADDED", deploy("off", "4", disabled))
		child.sendEvent("ADDED", deploy("gone", "5", deleting))
		child.sendEvent("BOOKMARK", object{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": object{"resourceVersion": "child+/="}})
		close(child.done)
		again := a.ownedRequests(map[string]string{deploymentPath: "child+/="})
		again[deploymentPath].sendEvent("ADDED", deploy("valid", "7", blair))
		a.get("blair").ok(blair)
		stopManager(a, syscall.SIGTERM, streams[people], again[deploymentPath])
	})
	for _, mode := range []string{"replacement", "missing"} {
		t.Run("live-uid-"+mode, func(t *testing.T) {
			a, streams := direct(t, alex, blair)
			child := streams[deploymentPath]
			child.sendEvent("ADDED", deploy("web", "2", alex))
			live := personObject("alex", "3", object{"message": "do not write"}, nil)
			if mode == "replacement" {
				live["metadata"].(object)["uid"] = "replacement"
			}
			a.get("alex").ok(live)
			child.sendEvent("ADDED", deploy("next", "4", blair))
			a.get("blair").ok(blair)
			stopManager(a, syscall.SIGTERM, streams[people], child)
		})
	}
	t.Run("relist-diff", func(t *testing.T) {
		unchanged, removed := ownerRoot("unchanged"), ownerRoot("removed")
		a := start(t, false, alex, blair, unchanged, removed)
		stable := deploy("stable", "1", unchanged)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deploy", stable, deploy("move", "2", alex), deploy("gone", "3", removed)))
		a.ownedRequests(nil, unchanged, alex, removed)
		streams := a.ownedRequests(map[string]string{people: "root", deploymentPath: "deploy"})
		child := streams[deploymentPath]
		child.sendEvent("ERROR", exchange{}.reject(410).response)
		close(child.done)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "fresh", stable, deploy("move", "4", blair)))
		again := a.ownedRequests(map[string]string{deploymentPath: "fresh"}, alex, blair, removed)
		again[deploymentPath].sendEvent("MODIFIED", deploy("move", "4", blair))
		close(again[deploymentPath].done)
		last := a.ownedRequests(map[string]string{deploymentPath: "4"})
		stopManager(a, syscall.SIGTERM, streams[people], last[deploymentPath])
	})
	for name, mutate := range map[string]func(object){
		"wrong-scope": func(v object) { v["metadata"].(object)["namespace"] = "other" },
		"wrong-kind":  func(v object) { v["kind"] = "ReplicaSet" },
		"missing-rv":  func(v object) { delete(v["metadata"].(object), "resourceVersion") },
		"bad-refs":    func(v object) { v["metadata"].(object)["ownerReferences"] = "invalid" },
	} {
		t.Run("invalid-event-"+name, func(t *testing.T) {
			a, streams := direct(t, alex)
			bad := deploy("web", "2", alex)
			mutate(bad)
			streams[deploymentPath].sendEvent("ADDED", bad)
			close(streams[deploymentPath].done)
			a.failed("dev-sync")
			disconnected(t, streams[people])
		})
	}
	t.Run("child-preflight", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", electionArgs+" --cache "+ownsDeployment+" --owns=dev-sync,v1,Namespace", false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.discover("/api/v1", coreDiscovery, namespaces)
		a.failed("dev-sync")
	})
	var tooDeep strings.Builder
	for i := 0; i < 64; i++ {
		fmt.Fprintf(&tooDeep, " --owns=dev-sync,apps/v1,Child%d", i)
	}
	for name, flags := range map[string]string{
		"unknown":       devController + " --watch --cache --owns=missing,apps/v1,Deployment",
		"cluster-root":  clusterController + " --watch --cache --owns=cluster-sync,apps/v1,Deployment",
		"duplicate":     ownedManager + " " + ownsDeployment,
		"root-cycle":    ownedManager + " --owns=dev-sync,lab.example/v1,Person",
		"missing-cache": devController + " --watch " + ownsDeployment,
		"missing-watch": devController + " --cache " + ownsDeployment,
		"malformed":     devController + " --cache --watch --owns=dev-sync,Deployment",
		"bad-version":   devController + " --cache --watch --owns=dev-sync,../v1,Deployment",
		"too-deep":      devController + " --watch --cache" + tooDeep.String(),
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", flags, false).finish(true) })
	}
}
