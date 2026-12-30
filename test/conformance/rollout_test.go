package conformance

import (
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"testing"
)

const (
	reloadLabel      = "reload.lab.example/enabled"
	reloadKey        = "reload.lab.example/configmaps"
	rolloutDiscovery = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"apps/v1","resources":[
		{"name":"deployments","kind":"Deployment","namespaced":true},
		{"name":"statefulsets","kind":"StatefulSet","namespaced":true},
		{"name":"daemonsets","kind":"DaemonSet","namespaced":true}]}`
)

func rolloutRoot(kind, rv string, pod object, previous string) object {
	o := ownedItem(kind, "app", rv)
	o["metadata"].(object)["labels"] = object{reloadLabel: "true"}
	o["metadata"].(object)["annotations"] = object{reloadKey: "top-level"}
	annotations := object{"preserve": "unmanaged"}
	if previous != "" {
		annotations[reloadKey] = previous
	}
	o["spec"] = object{"template": object{"metadata": object{"annotations": annotations}, "spec": pod}}
	return o
}

func rolloutPatch(a *reconcileAPI, path, rv string, value any) request {
	a.t.Helper()
	meta := object{"annotations": object{reloadKey: value}}
	return operatorMutation(a, "PATCH", path+"/app", object{"metadata": object{"resourceVersion": rv}, "spec": object{"template": object{"metadata": meta}}})
}

func TestRollout(t *testing.T) {
	binary := clientBinary(t)
	const (
		deploy  = "Deployment"
		single  = `{"site":{"uid":"uid-site","resourceVersion":"2"}}`
		missing = `{"site":null}`
	)
	scope := func(kind string) string { return "/apis/apps/v1/namespaces/dev/" + strings.ToLower(kind) + "s" }
	start := func(t *testing.T, ns string, kinds ...string) (*reconcileAPI, map[string]request) {
		t.Helper()
		flags := ns + " --watch"
		for _, k := range kinds {
			flags += " --workload=" + k
		}
		if len(kinds) == 0 {
			kinds = []string{deploy}
		}
		a := startRuntime(t, binary, "rollout", flags, false)
		paths := map[string]string{}
		for _, k := range kinds {
			path := scope(k)
			if ns == "*" {
				path = strings.Replace(path, "/namespaces/dev", "", 1)
			}
			paths[k] = path
			a.discover("/apis/apps/v1", rolloutDiscovery, path)
		}
		for _, k := range kinds {
			a.expect("GET", paths[k], url.Values{"labelSelector": {reloadLabel + "=true"}}).ok(ownedList(k, k))
		}
		roots := map[string]request{}
		for len(roots) < len(kinds) {
			r := a.receive("GET", "workload watch")
			k := r.URL.Query().Get("resourceVersion")
			if r.Method != "GET" || r.URL.Path != paths[k] || roots[k].Request != nil {
				t.Fatalf("unexpected %s %s", r.Method, r.URL)
			}
			a.checkRequest(r, url.Values{"labelSelector": {reloadLabel + "=true"}, "watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {k}})
			r.ResponseWriter.(http.Flusher).Flush()
			roots[k] = r
		}
		return a, roots
	}
	load := func(a *reconcileAPI, path string, live object, items ...object) request {
		a.t.Helper()
		a.discover("/api/v1", coreDiscovery, path)
		a.expect("GET", configsPath, nil).ok(snapshot("config", items...).response)
		return dynamicSyncedAt(a, path+"/app", configsPath, "config", live)
	}
	direct := func(name any) object { return object{"configMap": object{"name": name}} }
	pod := func(name string) object { return object{"volumes": []object{direct(name)}} }
	t.Run("all-reference-paths", func(t *testing.T) {
		a, roots := start(t, "dev")
		container := func(from, key string) object {
			return object{
				"envFrom": []object{{"configMapRef": object{"name": from}}, {"secretRef": object{"name": "secret"}}},
				"env":     []object{{"valueFrom": object{"configMapKeyRef": object{"name": key, "key": "port"}}}, {"valueFrom": object{"secretKeyRef": object{"name": "secret"}}}}}
		}
		spec := object{
			"volumes": []object{direct("z"), direct("z"), direct(nil), direct(""), direct(7), {"secret": object{"secretName": "secret"}},
				{"projected": object{"sources": []object{direct("projected"), direct("z"), {"secret": object{"name": "secret"}}}}}},
			"containers": []object{container("env", "key")}, "initContainers": []object{container("init", "absent")},
		}
		p := rolloutRoot(deploy, "1", spec, "")
		p["spec"].(object)["volumes"] = []object{direct("outside")}
		roots[deploy].sendEvent("ADDED", p)
		stream := load(a, deploymentPath, p, indexedConfig("z", "z+/="), indexedConfig("key", "3"), indexedConfig("init", "4"), indexedConfig("projected", "5"), indexedConfig("env", "6"), indexedConfig("secret", "8"))
		const expected = `{"absent":null,"env":{"uid":"uid-env","resourceVersion":"6"},"init":{"uid":"uid-init","resourceVersion":"4"},"key":{"uid":"uid-key","resourceVersion":"3"},"projected":{"uid":"uid-projected","resourceVersion":"5"},"z":{"uid":"uid-z","resourceVersion":"z+/="}}`
		rolloutPatch(a, deploymentPath, "1", expected).ok(p)
		stream.sendEvent("MODIFIED", indexedConfig("secret", "9"))
		close(stream.done)
		resumed := a.ownedRequests(map[string]string{configsPath: "9"})[configsPath]
		stopManager(a, syscall.SIGTERM, roots[deploy], resumed)
	})
	t.Run("miss-create-delete-recreate", func(t *testing.T) {
		a, roots := start(t, "dev")
		p := rolloutRoot(deploy, "1", pod("site"), "")
		roots[deploy].sendEvent("ADDED", p)
		stream := load(a, deploymentPath, p)
		rolloutPatch(a, deploymentPath, "1", missing).ok(p)
		for _, step := range []struct {
			event, rv, previous, want string
			cm                        object
		}{
			{"ADDED", "3", missing, single, indexedConfig("site", "2")},
			{"DELETED", "5", single, missing, indexedConfig("site", "4")},
		} {
			stream.sendEvent(step.event, step.cm)
			live := rolloutRoot(deploy, step.rv, pod("site"), step.previous)
			a.get("app").ok(live)
			rolloutPatch(a, deploymentPath, step.rv, step.want).ok(live)
		}
		stream.sendEvent("ERROR", exchange{}.reject(410).response)
		close(stream.done)
		recreated := indexedConfig("site", "6")
		recreated["metadata"].(object)["uid"] = "replacement"
		a.expect("GET", configsPath, nil).ok(snapshot("fresh", recreated).response)
		live := rolloutRoot(deploy, "7", pod("site"), missing)
		resumed := dynamicSyncedAt(a, deploymentPath+"/app", configsPath, "fresh", live)
		rolloutPatch(a, deploymentPath, "7", `{"site":{"uid":"replacement","resourceVersion":"6"}}`).ok(live)
		stopManager(a, syscall.SIGTERM, roots[deploy], resumed)
	})
	t.Run("rebind-and-clear", func(t *testing.T) {
		a, roots := start(t, "dev")
		root := roots[deploy]
		p := rolloutRoot(deploy, "1", pod("site"), single)
		root.sendEvent("ADDED", p)
		stream := load(a, deploymentPath, p, indexedConfig("site", "2"), indexedConfig("other", "3"))
		// The initial annotation is already exact. A root-only change must
		// use the synchronized cache directly and retain the same stream.
		const other = `{"other":{"uid":"uid-other","resourceVersion":"3"}}`
		live := rolloutRoot(deploy, "4", pod("other"), single)
		root.sendEvent("MODIFIED", live)
		rolloutPatch(a, deploymentPath, "4", other).ok(live)
		stream.sendEvent("MODIFIED", indexedConfig("site", "5"))
		close(stream.done)
		resumed := a.ownedRequests(map[string]string{configsPath: "5"})[configsPath]
		empty := rolloutRoot(deploy, "6", object{}, other)
		root.sendEvent("MODIFIED", empty)
		rolloutPatch(a, deploymentPath, "6", nil).ok(empty)
		disconnected(t, resumed)
		stopManager(a, syscall.SIGTERM, root)
	})
	t.Run("ignored-and-no-references", func(t *testing.T) {
		a, roots := start(t, "dev")
		r := roots[deploy]
		for _, name := range []string{"disabled", "terminating", "missing-uid", "empty"} {
			p := rolloutRoot(deploy, name, pod("site"), "")
			m := p["metadata"].(object)
			m["name"] = name
			switch name {
			case "disabled":
				m["labels"] = object{reloadLabel: "false"}
			case "terminating":
				m["deletionTimestamp"] = deletingAt
			case "missing-uid":
				delete(m, "uid")
			case "empty":
				p["spec"] = object{"template": object{"spec": object{}}}
			}
			r.sendEvent("ADDED", p)
		}
		last := rolloutRoot(deploy, "clear", object{}, "stale")
		r.sendEvent("ADDED", last)
		rolloutPatch(a, deploymentPath, "clear", nil).ok(last)
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("shared-across-kinds", func(t *testing.T) {
		kinds := []string{"StatefulSet", "DaemonSet", deploy}
		a, roots := start(t, "dev", kinds...)
		var stream request
		for i, kind := range kinds {
			p := rolloutRoot(kind, "1", pod("site"), "")
			roots[kind].sendEvent("ADDED", p)
			if i == 0 {
				stream = load(a, scope(kind), p, indexedConfig("site", "2"))
			}
			rolloutPatch(a, scope(kind), "1", single).ok(p)
		}
		// One ConfigMap change wakes all three queues. Hold each read until
		// all are in flight, then return already converged revisions.
		stream.sendEvent("MODIFIED", indexedConfig("site", "3"))
		pending := map[string]string{}
		for _, kind := range kinds {
			pending[scope(kind)+"/app"] = kind
		}
		held := map[string]request{}
		for len(pending) > 0 {
			r := a.receive("GET", "subscribed workload")
			kind, ok := pending[r.URL.Path]
			if !ok || r.Method != "GET" {
				t.Fatalf("unexpected %s %s", r.Method, r.URL)
			}
			a.checkRequest(r, nil)
			delete(pending, r.URL.Path)
			held[kind] = r
		}
		for kind, r := range held {
			r.ok(rolloutRoot(kind, "4", pod("site"), `{"site":{"uid":"uid-site","resourceVersion":"3"}}`))
		}
		stopManager(a, syscall.SIGTERM, stream, roots[kinds[0]], roots[kinds[1]], roots[kinds[2]])
	})
	t.Run("wildcard-retry-uid", func(t *testing.T) {
		a, roots := start(t, "*")
		p := rolloutRoot(deploy, "1", pod("site"), "")
		roots[deploy].sendEvent("ADDED", p)
		stream := load(a, deploymentPath, p, indexedConfig("site", "2"))
		rolloutPatch(a, deploymentPath, "1", single).reject(409)
		replacement := rolloutRoot(deploy, "3", pod("site"), "")
		replacement["metadata"].(object)["uid"] = "different"
		a.get("app").ok(replacement)
		marker := rolloutRoot(deploy, "4", object{}, "stale")
		marker["metadata"].(object)["uid"] = "different"
		roots[deploy].sendEvent("MODIFIED", marker)
		rolloutPatch(a, deploymentPath, "4", nil).ok(marker)
		stopManager(a, syscall.SIGTERM, roots[deploy], stream)
	})
	for name, flags := range map[string]string{
		"missing-watch": "", "unknown": "--watch --workload=ReplicaSet", "case": "--watch --workload=deployment", "empty": "--watch --workload=",
		"duplicate": "--watch --workload=Deployment --workload=Deployment", "controller": "--watch --controller=message",
		"conditions": "--watch --conditions", "verify": "--watch --verify-after-ms=10",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "rollout", "dev "+flags, false).finish(true) })
	}
}
