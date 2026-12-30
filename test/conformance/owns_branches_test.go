package conformance

import (
	"strings"
	"syscall"
	"testing"
)

func TestManagerOwnsBranches(t *testing.T) {
	binary := clientBinary(t)
	const (
		directReplica = ownsReplicaSet + ",lab.example/v1,Person"
		siblings      = ownedManager + " " + directReplica
		branch        = siblings + " --owns=dev-sync,v1,ConfigMap,apps/v1,Deployment --owns=dev-sync,v1,Secret"
		core          = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[
			{"name":"configmaps","kind":"ConfigMap","namespaced":true},
			{"name":"secrets","kind":"Secret","namespaced":true}
		]}`
		secrets = "/api/v1/namespaces/dev/secrets"
	)
	alex, blair := ownerRoot("alex"), ownerRoot("blair")
	owner := func(kind, name, rv string, parent object) object {
		p := ownedItem(kind, name, rv, controllerRef(parent))
		if kind == "ConfigMap" || kind == "Secret" {
			p["apiVersion"] = "v1"
		}
		return p
	}
	start := func(t *testing.T, flags string, roots ...object) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", flags, false)
		registrations := 1
		if strings.Contains(flags, ownerController) {
			registrations = 2
		}
		for range registrations {
			a.discover("/apis/lab.example/v1", groupDiscovery, people)
			a.discover("/apis/apps/v1", appsDiscovery, people)
			a.discover("/apis/apps/v1", appsDiscovery, people)
		}
		if flags == branch {
			for range 2 {
				a.discover("/api/v1", core, people)
			}
		}
		a.page("").ok(personList("root", roots...))
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deploys"))
		return a
	}
	tree := func(t *testing.T) (*reconcileAPI, map[string]request) {
		t.Helper()
		a := start(t, branch, alex, blair)
		a.expect("GET", replicaSetPath, nil).ok(ownedList("ReplicaSet", "sets"))
		a.expect("GET", configsPath, nil).ok(snapshot("config").response)
		page := snapshot("secret").response
		page["kind"] = "SecretList"
		a.expect("GET", secrets, nil).ok(page)
		return a, a.ownedRequests(map[string]string{people: "root", deploymentPath: "deploys", replicaSetPath: "sets", configsPath: "config", secrets: "secret"})
	}
	stop := func(a *reconcileAPI, streams map[string]request) {
		a.t.Helper()
		held := make([]request, 0, len(streams))
		for _, s := range streams {
			held = append(held, s)
		}
		stopManager(a, syscall.SIGTERM, held...)
	}
	t.Run("nonadjacent-and-legacy", func(t *testing.T) {
		a, streams := tree(t)
		dep := owner("Deployment", "same", "1", alex)
		set := owner("ReplicaSet", "same", "2", blair)
		streams[deploymentPath].sendEvent("ADDED", dep)
		a.get("alex").ok(alex)
		streams[replicaSetPath].sendEvent("ADDED", set)
		a.get("blair").ok(blair)
		// ConfigMap explicitly skips the sibling ReplicaSet. The following
		// three-field Secret declaration must still attach to ConfigMap.
		cfg := owner("ConfigMap", "cfg", "3", dep)
		streams[configsPath].sendEvent("ADDED", cfg)
		a.get("alex").ok(alex)
		streams[secrets].sendEvent("ADDED", owner("Secret", "token", "4", cfg))
		a.get("alex").ok(alex)
		streams[deploymentPath].sendEvent("MODIFIED", owner("Deployment", "same", "5", blair))
		a.ownedRequests(nil, alex, blair)
		streams[secrets].sendEvent("MODIFIED", owner("Secret", "token", "6", cfg))
		a.get("blair").ok(blair)
		stop(a, streams)
	})
	t.Run("wrong-branch", func(t *testing.T) {
		a, streams := tree(t)
		dep, set := owner("Deployment", "same", "1", alex), owner("ReplicaSet", "same", "2", blair)
		streams[deploymentPath].sendEvent("ADDED", dep)
		a.get("alex").ok(alex)
		streams[replicaSetPath].sendEvent("ADDED", set)
		a.get("blair").ok(blair)
		for field, value := range map[string]string{"uid": "stale", "apiVersion": "apps/v2", "kind": "ReplicaSet"} {
			bad := owner("ConfigMap", field, "3", dep)
			bad["metadata"].(object)["ownerReferences"].([]object)[0][field] = value
			streams[configsPath].sendEvent("ADDED", bad)
		}
		streams[configsPath].sendEvent("ADDED", owner("ConfigMap", "wrong", "4", set))
		close(streams[configsPath].done)
		streams[configsPath] = a.ownedRequests(map[string]string{configsPath: "4"})[configsPath]
		streams[configsPath].sendEvent("ADDED", owner("ConfigMap", "right", "5", dep))
		a.get("alex").ok(alex)
		stop(a, streams)
	})
	t.Run("late-root-on-sibling", func(t *testing.T) {
		a := start(t, siblings)
		a.expect("GET", replicaSetPath, nil).ok(ownedList("ReplicaSet", "sets", owner("ReplicaSet", "rs", "1", blair)))
		streams := a.ownedRequests(map[string]string{people: "root", deploymentPath: "deploys", replicaSetPath: "sets"})
		streams[people].sendEvent("ADDED", blair)
		a.get("blair").ok(blair)
		stop(a, streams)
	})
	t.Run("relist-reparents-branch", func(t *testing.T) {
		a, streams := tree(t)
		first, second := owner("Deployment", "one", "1", alex), owner("Deployment", "two", "2", blair)
		streams[deploymentPath].sendEvent("ADDED", first)
		a.get("alex").ok(alex)
		streams[deploymentPath].sendEvent("ADDED", second)
		a.get("blair").ok(blair)
		streams[configsPath].sendEvent("ADDED", owner("ConfigMap", "cfg", "3", first))
		a.get("alex").ok(alex)
		streams[configsPath].sendEvent("ERROR", exchange{}.reject(410).response)
		close(streams[configsPath].done)
		moved := owner("ConfigMap", "cfg", "4", second)
		a.expect("GET", configsPath, nil).ok(snapshot("fresh", moved).response)
		streams[configsPath] = a.ownedRequests(map[string]string{configsPath: "fresh"}, alex, blair)[configsPath]
		streams[secrets].sendEvent("ADDED", owner("Secret", "token", "5", moved))
		a.get("blair").ok(blair)
		stop(a, streams)
	})
	t.Run("shared-stream-distinct-parents", func(t *testing.T) {
		flags := siblings + " --share-informers " + ownerController + " --owns=owners,apps/v1,Deployment --owns=owners,apps/v1,ReplicaSet"
		a := start(t, flags, alex, blair)
		a.expect("GET", replicaSetPath, nil).ok(ownedList("ReplicaSet", "sets"))
		streams := a.ownedRequests(map[string]string{people: "root", deploymentPath: "deploys", replicaSetPath: "sets"})
		dep := owner("Deployment", "web", "1", alex)
		streams[deploymentPath].sendEvent("ADDED", dep)
		for range 2 {
			a.get("alex").ok(alex)
		}
		// Each read offers both policies a repair. Exactly the subscriber
		// whose declared parent matches can write its own annotation.
		for _, tc := range []struct {
			name, rv, annotation string
			parent               object
		}{
			{"alex", "2", ownerKey, dep}, {"blair", "3", key, blair},
		} {
			streams[replicaSetPath].sendEvent("ADDED", owner("ReplicaSet", tc.name, tc.rv, tc.parent))
			p := ownerRoot(tc.name)
			p["metadata"].(object)["resourceVersion"] = tc.rv
			p["spec"] = object{"message": "repair", "owner": "repair"}
			a.get(tc.name).ok(p)
			a.patch(tc.name, tc.rv, object{tc.annotation: "repair"}).ok(p)
		}
		stop(a, streams)
	})
	for name, flags := range map[string]string{
		"unknown":                 ownedManager + " " + ownsReplicaSet + ",v1,ConfigMap",
		"self":                    ownedManager + " " + ownsReplicaSet + ",apps/v1,ReplicaSet",
		"forward":                 devController + informerFlags + " " + ownsReplicaSet + ",apps/v1,Deployment " + ownsDeployment,
		"wrong-version":           ownedManager + " " + ownsReplicaSet + ",apps/v2,Deployment",
		"missing-kind":            ownedManager + " " + ownsReplicaSet + ",apps/v1",
		"empty-kind":              ownedManager + " " + ownsReplicaSet + ",apps/v1,",
		"too-many-fields":         siblings + ",extra",
		"repeat-child":            siblings + " " + ownsReplicaSet + ",apps/v1,Deployment",
		"duplicate-map":           siblings + " --map=dev-sync,apps/v1,ReplicaSet,metadata.name,spec.name",
		"mapped-parent":           ownedManager + mapConfigs + " " + ownsReplicaSet + ",v1,ConfigMap",
		"other-controller-parent": ownedManager + " " + ownerController + " --owns=owners,apps/v1,ReplicaSet,apps/v1,Deployment",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", flags, false).finish(true) })
	}
}
