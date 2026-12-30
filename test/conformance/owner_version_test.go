package conformance

import (
	"strconv"
	"strings"
	"syscall"
	"testing"
)

func TestOwnerVersion(t *testing.T) {
	binary := clientBinary(t)
	const (
		beta           = "lab.example/v1beta1"
		aliasDiscovery = "/apis/" + beta
		discovery      = "/apis/" + personVersion
		owner          = " --owner-version=dev-sync,lab.example/v1,Person," + beta
		operator       = " --owner-version=" + beta
		cm             = configsPath + "/kai"
		item           = greetings + "/kai"
	)
	alias := func(resources string) string { return strings.Replace(resources, personVersion, beta, 1) }
	setup := func(t *testing.T, args string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", ownedManager+args, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		return a
	}
	ref := func(root object) object {
		r := controllerRef(root)
		r["apiVersion"] = beta
		return r
	}
	// Owner versions affect resolution of references only. The alternate
	// group/version does not acquire its own list, watch or mutation path.
	for _, shared := range []bool{false, true} {
		args, name := owner, "direct"
		if shared {
			args += " --share-informers"
			name = "shared"
		}
		t.Run(name, func(t *testing.T) {
			a := setup(t, args)
			a.discover(aliasDiscovery, alias(groupDiscovery), people)
			p := ownerRoot("kai")
			a.page("").ok(personList("roots", p))
			a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps"))
			streams := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps"})
			s := streams[deploymentPath]
			for field, value := range map[string]any{"uid": "stale", "name": "wrong", "kind": "Wrong", "apiVersion": "lab.example/v1alpha1", "controller": false} {
				r := ref(p)
				r[field] = value
				s.sendEvent("ADDED", ownedItem("Deployment", strings.ToLower(field), field, r))
			}
			s.sendEvent("BOOKMARK", object{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": object{"resourceVersion": "checked"}})
			close(s.done)
			s = a.ownedRequests(map[string]string{deploymentPath: "checked"})[deploymentPath]
			s.sendEvent("ADDED", ownedItem("Deployment", "web", "2", ref(p)))
			live := ownerRoot("kai")
			live["spec"] = object{"message": "changed"}
			live["metadata"].(object)["resourceVersion"] = "3"
			a.get("kai").ok(live)
			a.patch("kai", "3", object{key: "changed"}).ok(live)
			s.sendEvent("DELETED", ownedItem("Deployment", "web", "4", ref(p)))
			a.get("kai").ok(p)
			stopManager(a, syscall.SIGTERM, streams[people], s)
		})
	}
	t.Run("intermediate", func(t *testing.T) {
		a := setup(t, " "+ownsReplicaSet+" --owner-version=dev-sync,apps/v1,Deployment,apps/v1beta1")
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.discover("/apis/apps/v1beta1", strings.Replace(appsDiscovery, "apps/v1", "apps/v1beta1", 1), people)
		p := ownerRoot("kai")
		d := ownedItem("Deployment", "web", "1", controllerRef(p))
		a.page("").ok(personList("roots", p))
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", d))
		a.expect("GET", replicaSetPath, nil).ok(ownedList("ReplicaSet", "sets"))
		a.get("kai").ok(p)
		streams := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps", replicaSetPath: "sets"})
		r := controllerRef(d)
		r["apiVersion"] = "apps/v1beta1"
		streams[replicaSetPath].sendEvent("ADDED", ownedItem("ReplicaSet", "rs", "2", r))
		a.get("kai").ok(p)
		stopManager(a, syscall.SIGTERM, streams[people], streams[deploymentPath], streams[replicaSetPath])
	})
	for name, resources := range map[string]string{
		"scope":    strings.ReplaceAll(alias(groupDiscovery), "true", "false"),
		"plural":   strings.ReplaceAll(alias(groupDiscovery), "people", "persons"),
		"kind":     strings.ReplaceAll(alias(groupDiscovery), "Person", "Someone"),
		"version":  groupDiscovery,
		"unserved": "",
	} {
		t.Run("reject-discovery-"+name, func(t *testing.T) {
			a := setup(t, owner)
			if resources == "" {
				a.expect("GET", aliasDiscovery, nil).reject(404)
			} else {
				a.discover(aliasDiscovery, resources, people)
			}
			a.finish(true)
		})
	}
	for name, args := range map[string]string{
		"same":              strings.Replace(owner, beta, personVersion, 1),
		"group":             strings.Replace(owner, beta, "other.example/v1", 1),
		"unknown":           strings.Replace(owner, "dev-sync", "absent", 1),
		"unregistered-kind": strings.Replace(owner, "Person", "Thing", 1),
		"duplicate":         owner + owner,
		"extra":             owner + ",extra",
		"missing":           strings.TrimSuffix(owner, ","+beta),
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", ownedManager+args, false).finish(true) })
	}
	// Existing children can reference an older served version. New children
	// must still record the actual parent's current GVK.
	for _, mode := range []string{"repair", "cleanup", "stale-uid", "unverified", "default", "create"} {
		t.Run("operator-"+mode, func(t *testing.T) {
			flags := "dev"
			if mode != "default" {
				flags += operator
			}
			a := startRuntime(t, binary, "operator", flags, false)
			a.discover(discovery, greetingDiscovery, greetings)
			if mode != "default" {
				a.discover(aliasDiscovery, alias(greetingDiscovery), greetings)
			}
			p := greeting("kai", "1", "hello", "peer.example/protect", greetingFinalizer)
			if mode == "cleanup" {
				p["metadata"].(object)["deletionTimestamp"] = deletingAt
			}
			a.expect("GET", greetings, nil).ok(greetingList("roots", p))
			a.discover("/api/v1", coreDiscovery, greetings)
			child := greetingConfig(p, "2", "old")
			r := ref(p)
			if mode == "stale-uid" {
				r["uid"] = "old"
			}
			if mode == "unverified" {
				r["apiVersion"] = "lab.example/v1alpha1"
			}
			child["metadata"].(object)["ownerReferences"] = []object{r}
			get := a.expect("GET", cm, nil)
			if mode == "create" {
				get.reject(404)
			} else {
				get.ok(child)
			}
			reason := "Reconciled"
			switch mode {
			case "cleanup":
				operatorMutation(a, "DELETE", cm, object{"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": object{"uid": "child-kai", "resourceVersion": "2"}}).ok(child)
				a.get("kai").ok(p)
				a.expect("GET", cm, nil).reject(404)
				operatorMutation(a, "PATCH", item, object{"metadata": object{"resourceVersion": "1", "finalizers": []string{"peer.example/protect"}}}).ok(p)
				a.finish(false)
				return
			case "repair":
				child["data"] = object{"message": "hello"}
				child["metadata"].(object)["resourceVersion"] = "3"
				operatorMutation(a, "PATCH", cm, object{"metadata": object{"resourceVersion": "2"}, "data": object{"message": "hello"}}).ok(child)
			case "create":
				operatorMutation(a, "POST", configsPath, greetingConfig(p, "", "hello")).ok(greetingConfig(p, "3", "hello"))
			default:
				reason = "NameConflict"
			}
			operatorMutation(a, "PATCH", item+"/status", object{"metadata": object{"resourceVersion": "1"}, "status": greetingStatus(3, reason)}).ok(p)
			a.finish(false)
		})
	}
	t.Run("operator-watch", func(t *testing.T) {
		a := startRuntime(t, binary, "operator", "dev --watch"+operator, false)
		a.discover(discovery, greetingDiscovery, greetings)
		a.discover("/api/v1", coreDiscovery, greetings)
		a.discover(aliasDiscovery, alias(greetingDiscovery), greetings)
		a.expect("GET", greetings, nil).ok(greetingList("roots"))
		a.expect("GET", configsPath, nil).ok(snapshot("items").response)
		w := a.ownedRequests(map[string]string{greetings: "roots", configsPath: "items"})
		stopManager(a, syscall.SIGTERM, w[greetings], w[configsPath])
	})
	t.Run("operator-limit", func(t *testing.T) {
		args := "dev"
		for i := range 33 {
			args += " --owner-version=lab.example/v" + strconv.Itoa(i+2)
		}
		startRuntime(t, binary, "operator", args, false).finish(true)
	})
}
