package conformance

import (
	"encoding/json"
	"io"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	greetings         = "/apis/lab.example/v1/namespaces/dev/greetings"
	greetingFinalizer = "lab.example/greeting"
	greetingResources = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"lab.example/v1","resources":[
		{"name":"greetings","kind":"Greeting","namespaced":true}`
	greetingDiscovery = greetingResources + `,{"name":"greetings/status","kind":"Greeting","namespaced":true}]}`
	deletingAt        = "2025-01-02T03:04:05Z"
)

// Greetings have no opt-in label. The operator owns one finalizer and the
// message on a same-name ConfigMap, leaving unrelated fields alone.
func greeting(name, rv string, message any, finalizers ...string) object {
	meta := object{"name": name, "namespace": "dev", "uid": "root-" + name, "resourceVersion": rv, "generation": 3}
	if finalizers != nil {
		meta["finalizers"] = finalizers
	}
	return object{"apiVersion": personVersion, "kind": "Greeting", "metadata": meta, "spec": object{"message": message}}
}

func greetingList(rv string, items ...object) object {
	page := snapshot(rv, items...).response
	page["apiVersion"], page["kind"] = personVersion, "GreetingList"
	return page
}

func greetingConfig(root object, rv, message string) object {
	name := root["metadata"].(object)["name"].(string)
	meta := object{"namespace": "dev", "name": name, "ownerReferences": []object{controllerRef(root)}}
	if rv != "" {
		meta["uid"], meta["resourceVersion"] = "child-"+name, rv
	}
	return object{"apiVersion": "v1", "kind": "ConfigMap", "metadata": meta, "data": object{"message": message}}
}

func greetingStatus(generation int, reason string) object {
	return object{"observedGeneration": generation, "ready": reason == "Reconciled", "reason": reason}
}

func operatorMutation(a *reconcileAPI, method, path string, body object) request {
	a.t.Helper()
	r := a.expect(method, path, nil)
	media := "application/json"
	if method == "PATCH" {
		media = "application/merge-patch+json"
	}
	if got := r.Request.Header.Get("Content-Type"); got != media {
		a.t.Fatalf("%s %s type %q, want %q", method, path, got, media)
	}
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		a.t.Fatal(err)
	}
	want, err := json.Marshal(body)
	if err != nil {
		a.t.Fatal(err)
	}
	checkClientJSON(a.t, raw, string(want))
	return r
}

func TestOperator(t *testing.T) {
	binary := clientBinary(t)
	const (
		item  = greetings + "/kai"
		child = configsPath + "/kai"
		other = "other.example/protect"
	)
	start := func(t *testing.T, flags string, items ...object) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "operator", "dev "+flags, false)
		a.discover("/apis/lab.example/v1", greetingDiscovery, greetings)
		if strings.Contains(flags, "--watch") {
			a.discover("/api/v1", coreDiscovery, greetings)
		}
		a.expect("GET", greetings, nil).ok(greetingList("roots", items...))
		return a
	}
	config := func(a *reconcileAPI) request {
		a.t.Helper()
		a.discover("/api/v1", coreDiscovery, greetings)
		return a.expect("GET", child, nil)
	}
	finalizers := func(a *reconcileAPI, rv string, values ...string) request {
		a.t.Helper()
		return operatorMutation(a, "PATCH", item, object{"metadata": object{"resourceVersion": rv, "finalizers": append([]string{}, values...)}})
	}
	status := func(a *reconcileAPI, rv string, generation int, reason string) request {
		a.t.Helper()
		return operatorMutation(a, "PATCH", item+"/status", object{"metadata": object{"resourceVersion": rv}, "status": greetingStatus(generation, reason)})
	}
	repair := func(a *reconcileAPI, rv, message string) request {
		a.t.Helper()
		return operatorMutation(a, "PATCH", child, object{"metadata": object{"resourceVersion": rv}, "data": object{"message": message}})
	}
	remove := func(a *reconcileAPI, rv string) request {
		a.t.Helper()
		return operatorMutation(a, "DELETE", child, object{"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": object{"uid": "child-kai", "resourceVersion": rv}})
	}
	active := func(rv string) object { return greeting("kai", rv, "hello", greetingFinalizer) }
	deleting := func(rv string, values ...string) object {
		p := greeting("kai", rv, nil, values...)
		p["metadata"].(object)["deletionTimestamp"] = deletingAt
		return p
	}
	t.Run("empty", func(t *testing.T) {
		start(t, "").finish(false)
	})
	t.Run("finalize-create-and-report", func(t *testing.T) {
		p := greeting("kai", "1", "old", other)
		a := start(t, "--workers=1", p)
		registered := greeting("kai", "2", "old", other, greetingFinalizer)
		finalizers(a, "1", other, greetingFinalizer).ok(registered)
		// The message and generation changed before the scheduled live read.
		live := greeting("kai", "3", "new", other, greetingFinalizer)
		live["metadata"].(object)["generation"] = 4
		a.get("kai").ok(live)
		config(a).reject(404)
		operatorMutation(a, "POST", configsPath, greetingConfig(live, "", "new")).reply(exchange{status: 201, response: greetingConfig(live, "4", "new")})
		status(a, "3", 4, "Reconciled").ok(live)
		a.finish(false)
	})
	t.Run("repair-empty-message", func(t *testing.T) {
		p := greeting("kai", "1", "", greetingFinalizer)
		existing := greetingConfig(p, "2", "stale")
		existing["data"].(object)["other"] = "keep"
		existing["metadata"].(object)["annotations"] = object{"other": "keep"}
		a := start(t, "", p)
		config(a).ok(existing)
		repair(a, "2", "").ok(greetingConfig(p, "3", ""))
		status(a, "1", 3, "Reconciled").ok(p)
		a.finish(false)
	})
	t.Run("converged", func(t *testing.T) {
		p := active("1")
		p["status"] = greetingStatus(3, "Reconciled")
		a := start(t, "", p)
		config(a).ok(greetingConfig(p, "2", "hello"))
		a.finish(false)
	})
	t.Run("case-sensitive-spec", func(t *testing.T) {
		p := greeting("kai", "1", nil)
		p["spec"] = object{"Message": "hello"}
		a := start(t, "", p)
		status(a, "1", 3, "InvalidSpec").ok(p)
		a.finish(false)
	})
	t.Run("case-sensitive-data", func(t *testing.T) {
		p := active("1")
		p["status"] = greetingStatus(3, "Reconciled")
		cm := greetingConfig(p, "2", "hello")
		cm["data"] = object{"Message": "hello"}
		a := start(t, "", p)
		config(a).ok(cm)
		repair(a, "2", "hello").ok(greetingConfig(p, "3", "hello"))
		a.finish(false)
	})
	for _, field := range []string{"ready", "reason", "observedGeneration"} {
		t.Run("case-sensitive-status-"+field, func(t *testing.T) {
			p := active("1")
			s := greetingStatus(3, "Reconciled")
			s[strings.ToUpper(field)] = s[field]
			delete(s, field)
			p["status"] = s
			a := start(t, "", p)
			config(a).ok(greetingConfig(p, "2", "hello"))
			status(a, "1", 3, "Reconciled").ok(p)
			a.finish(false)
		})
	}
	t.Run("create-conflict-foreign", func(t *testing.T) {
		p := active("1")
		a := start(t, "--retry-base-ms=20", p)
		config(a).reject(404)
		conflict := exchange{}.reject(409)
		conflict.response["reason"] = "AlreadyExists"
		operatorMutation(a, "POST", configsPath, greetingConfig(p, "", "hello")).reply(conflict)
		fresh := active("2")
		a.get("kai").ok(fresh)
		cm := greetingConfig(fresh, "3", "other")
		delete(cm["metadata"].(object), "ownerReferences")
		a.expect("GET", child, nil).ok(cm)
		status(a, "2", 3, "NameConflict").ok(fresh)
		a.finish(false)
	})
	for _, stage := range []string{"terminating-child", "child-patch-not-found"} {
		t.Run(stage, func(t *testing.T) {
			p := active("1")
			a := start(t, "", p)
			cm := greetingConfig(p, "2", "old")
			if stage == "terminating-child" {
				cm["metadata"].(object)["deletionTimestamp"] = deletingAt
			}
			r := config(a)
			begin := time.Now()
			r.ok(cm)
			if stage == "child-patch-not-found" {
				repair(a, "2", "hello").reject(404)
			}
			next := a.get("kai")
			if stage == "terminating-child" {
				checkDelay(t, begin, 80*time.Millisecond, 2*time.Second)
			}
			fresh := greeting("kai", "3", "new", greetingFinalizer)
			next.ok(fresh)
			a.expect("GET", child, nil).reject(404)
			operatorMutation(a, "POST", configsPath, greetingConfig(fresh, "", "new")).reply(exchange{status: 201, response: greetingConfig(fresh, "4", "new")})
			status(a, "3", 3, "Reconciled").ok(fresh)
			a.finish(false)
		})
	}
	t.Run("finalizer-requeue-replacement", func(t *testing.T) {
		a := start(t, "", greeting("kai", "1", "hello"))
		finalizers(a, "1", greetingFinalizer).ok(active("2"))
		newRoot := active("3")
		newRoot["metadata"].(object)["uid"] = "replacement"
		a.get("kai").ok(newRoot)
		a.finish(false)
	})
	t.Run("invalid-already-reported", func(t *testing.T) {
		p := greeting("kai", "1", nil)
		p["status"] = greetingStatus(3, "InvalidSpec")
		start(t, "", p).finish(false)
	})
	t.Run("stale-status-only", func(t *testing.T) {
		p := active("1")
		p["status"] = greetingStatus(2, "Reconciled")
		a := start(t, "", p)
		config(a).ok(greetingConfig(p, "2", "hello"))
		status(a, "1", 3, "Reconciled").ok(p)
		a.finish(false)
	})
	for _, mode := range []string{"status-only", "drift", "ambiguous", "ambiguous-delete"} {
		t.Run("multiple-owners-"+mode, func(t *testing.T) {
			p := active("1")
			if mode == "ambiguous-delete" {
				p = deleting("1", greetingFinalizer)
			}
			cm := greetingConfig(p, "2", "hello")
			peer := controllerRef(greeting("peer", "1", "other"))
			peer["controller"] = mode == "ambiguous" || mode == "ambiguous-delete"
			cm["metadata"].(object)["ownerReferences"] = []object{peer, controllerRef(p)}
			cm["metadata"].(object)["labels"] = object{"team": "other"}
			cm["data"].(object)["unmanaged"] = "keep"
			if mode != "status-only" {
				cm["data"].(object)["message"] = "stale"
			}
			a := start(t, "", p)
			config(a).ok(cm)
			switch mode {
			case "ambiguous-delete":
				finalizers(a, "1").ok(deleting("3"))
			case "ambiguous":
				status(a, "1", 3, "NameConflict").ok(p)
			default:
				if mode == "drift" {
					repair(a, "2", "hello").ok(greetingConfig(p, "3", "hello"))
				}
				status(a, "1", 3, "Reconciled").ok(p)
			}
			a.finish(false)
		})
	}
	for _, kind := range []string{"absent", "null", "number", "missing-spec"} {
		t.Run("invalid-"+kind, func(t *testing.T) {
			p := greeting("kai", "1", nil)
			switch kind {
			case "absent":
				delete(p["spec"].(object), "message")
			case "number":
				p["spec"].(object)["message"] = 3
			case "missing-spec":
				delete(p, "spec")
			}
			a := start(t, "", p)
			status(a, "1", 3, "InvalidSpec").ok(p)
			a.finish(false)
		})
	}
	for _, field := range []string{"missing", "apiVersion", "kind", "name", "uid", "controller"} {
		t.Run("foreign-"+field, func(t *testing.T) {
			p := active("1")
			cm := greetingConfig(p, "2", "stale")
			meta := cm["metadata"].(object)
			ref := meta["ownerReferences"].([]object)[0]
			switch field {
			case "missing":
				delete(meta, "ownerReferences")
			case "controller":
				ref[field] = false
			default:
				ref[field] = "other"
			}
			a := start(t, "", p)
			config(a).ok(cm)
			status(a, "1", 3, "NameConflict").ok(p)
			a.finish(false)
		})
	}
	for _, field := range []string{"uid", "resourceVersion"} {
		t.Run("root-missing-"+field, func(t *testing.T) {
			p := active("1")
			delete(p["metadata"].(object), field)
			start(t, "", p).finish(true)
		})
		t.Run("child-missing-"+field, func(t *testing.T) {
			p := active("1")
			cm := greetingConfig(p, "2", "wrong")
			delete(cm["metadata"].(object), field)
			a := start(t, "", p)
			config(a).ok(cm)
			a.finish(true)
		})
	}
	for name, problem := range map[string]func(object){
		"zero-code":   func(s object) { s["code"] = 0 },
		"string-code": func(s object) { s["code"] = "404" },
		"success":     func(s object) { s["status"] = "Success" },
	} {
		t.Run("inconsistent-not-found-"+name, func(t *testing.T) {
			a := start(t, "", deleting("1", greetingFinalizer))
			e := exchange{}.reject(404)
			problem(e.response)
			config(a).reply(e)
			a.finish(true)
		})
	}
	t.Run("delete-no-finalizer", func(t *testing.T) {
		start(t, "", deleting("1", other)).finish(false)
	})
	t.Run("delete-discovery-not-found", func(t *testing.T) {
		a := start(t, "", deleting("1", greetingFinalizer))
		// Discovery failure is not confirmation that a child is gone.
		a.expect("GET", "/api/v1", nil).reject(404)
		a.finish(true)
	})
	// Only a consistent HTTP 404 from a named GET proves absence. A DELETE
	// response may trigger a fresh check, but cannot release a finalizer.
	t.Run("embedded-not-found-delete", func(t *testing.T) {
		p := deleting("1", greetingFinalizer)
		a := start(t, "", p)
		config(a).ok(greetingConfig(p, "2", "old"))
		remove(a, "2").ok(exchange{}.reject(404).response)
		a.get("kai").ok(deleting("3", greetingFinalizer))
		a.expect("GET", child, nil).reject(404)
		finalizers(a, "3").ok(deleting("4"))
		a.finish(false)
	})
	t.Run("empty-not-found-get", func(t *testing.T) {
		a := start(t, "", deleting("1", greetingFinalizer))
		r := config(a)
		r.WriteHeader(404)
		close(r.done)
		finalizers(a, "1").ok(deleting("2"))
		a.finish(false)
	})
	for name, problem := range map[string]func(*exchange){
		"embedded-not-found":  func(e *exchange) { e.status = 200 },
		"forbidden-not-found": func(e *exchange) { e.status = 403 },
		"wrong-reason":        func(e *exchange) { e.response["reason"] = "Forbidden" },
		"wrong-code":          func(e *exchange) { e.response["code"] = 403 },
	} {
		for _, stage := range []string{"get", "create", "patch"} {
			t.Run(name+"-"+stage, func(t *testing.T) {
				p := active("1")
				if stage == "get" {
					p = deleting("1", greetingFinalizer)
				}
				a := start(t, "--max-attempts=1", p)
				r := config(a)
				if stage == "patch" {
					r.ok(greetingConfig(p, "2", "old"))
					r = repair(a, "2", "hello")
				}
				e := exchange{}.reject(404)
				problem(&e)
				r.reply(e)
				a.finish(true)
			})
		}
	}
	t.Run("delete-wrong-child-identity", func(t *testing.T) {
		p := deleting("1", greetingFinalizer)
		cm := greetingConfig(p, "2", "untouched")
		cm["metadata"].(object)["namespace"] = "other"
		a := start(t, "", p)
		config(a).ok(cm)
		a.finish(true)
	})
	t.Run("delete-foreign", func(t *testing.T) {
		p := deleting("1", other, greetingFinalizer, "another.example/cleanup")
		cm := greetingConfig(p, "2", "unchanged")
		cm["metadata"].(object)["ownerReferences"].([]object)[0]["uid"] = "foreign"
		a := start(t, "", p)
		config(a).ok(cm)
		finalizers(a, "1", other, "another.example/cleanup").ok(p)
		a.finish(false)
	})
	t.Run("delete-owned-and-wait", func(t *testing.T) {
		p := deleting("1", greetingFinalizer)
		cm := greetingConfig(p, "2", "old")
		a := start(t, "", p)
		config(a).ok(cm)
		del := remove(a, "2")
		begin := time.Now()
		del.ok(object{"apiVersion": "v1", "kind": "Status", "status": "Success"})
		next := a.get("kai")
		checkDelay(t, begin, 80*time.Millisecond, 2*time.Second)
		next.ok(deleting("3", greetingFinalizer))
		dying := greetingConfig(p, "4", "old")
		dying["metadata"].(object)["deletionTimestamp"] = deletingAt
		begin = time.Now()
		a.expect("GET", child, nil).ok(dying)
		last := a.get("kai")
		checkDelay(t, begin, 80*time.Millisecond, 2*time.Second)
		last.ok(deleting("5", greetingFinalizer))
		a.expect("GET", child, nil).reject(404)
		finalizers(a, "5").ok(deleting("6"))
		a.finish(false)
	})
	t.Run("delete-conflict-rechecks-ownership", func(t *testing.T) {
		p := deleting("1", greetingFinalizer)
		a := start(t, "--retry-base-ms=20", p)
		config(a).ok(greetingConfig(p, "2", "old"))
		remove(a, "2").reject(409)
		a.get("kai").ok(deleting("3", greetingFinalizer))
		foreign := greetingConfig(p, "4", "new")
		meta := foreign["metadata"].(object)
		meta["uid"] = "new"
		delete(meta, "ownerReferences")
		a.expect("GET", child, nil).ok(foreign)
		finalizers(a, "3").ok(deleting("5"))
		a.finish(false)
	})
	for _, cleanup := range []bool{false, true} {
		name := "missing-status"
		p := greeting("kai", "1", "hello")
		if cleanup {
			name = "cleanup-without-status"
			p = deleting("1", greetingFinalizer)
		}
		t.Run(name, func(t *testing.T) {
			a := startRuntime(t, binary, "operator", "dev", false)
			a.discover("/apis/lab.example/v1", greetingResources+`]}`, greetings)
			a.expect("GET", greetings, nil).ok(greetingList("roots", p))
			if cleanup {
				config(a).reject(404)
				finalizers(a, "1").ok(deleting("2"))
			}
			a.finish(!cleanup)
		})
	}
	t.Run("status-conflict", func(t *testing.T) {
		p := active("1")
		a := start(t, "--max-attempts=2 --retry-base-ms=60", p)
		config(a).ok(greetingConfig(p, "2", "hello"))
		r := status(a, "1", 3, "Reconciled")
		begin := time.Now()
		r.reject(409)
		retry := a.get("kai")
		checkDelay(t, begin, 45*time.Millisecond, 2*time.Second)
		fresh := greeting("kai", "3", "latest", greetingFinalizer)
		fresh["metadata"].(object)["generation"] = 4
		retry.ok(fresh)
		a.expect("GET", child, nil).ok(greetingConfig(p, "4", "hello"))
		repair(a, "4", "latest").ok(greetingConfig(p, "5", "latest"))
		status(a, "3", 4, "Reconciled").ok(fresh)
		a.finish(false)
	})
	t.Run("child-conflict-replacement", func(t *testing.T) {
		p := active("1")
		a := start(t, "--retry-base-ms=20", p)
		config(a).ok(greetingConfig(p, "2", "old"))
		repair(a, "2", "hello").reject(409)
		fresh := active("3")
		fresh["metadata"].(object)["uid"] = "replacement"
		a.get("kai").ok(fresh)
		a.finish(false)
	})
	t.Run("retry-after", func(t *testing.T) {
		a := start(t, "--retry-base-ms=20", active("1"))
		r := config(a)
		r.ResponseWriter.Header().Set("Retry-After", "1")
		begin := time.Now()
		r.reject(429)
		retry := a.get("kai")
		checkDelay(t, begin, 970*time.Millisecond, 3*time.Second)
		retry.reject(404)
		a.finish(false)
	})
	t.Run("handled-absence-does-not-delay-conflict", func(t *testing.T) {
		p := active("1")
		a := start(t, "--retry-base-ms=60", p)
		lookup := config(a)
		lookup.ResponseWriter.Header().Set("Retry-After", "3")
		lookup.reject(404)
		create := operatorMutation(a, "POST", configsPath, greetingConfig(p, "", "hello"))
		begin := time.Now()
		create.reject(409)
		retry := a.get("kai")
		checkDelay(t, begin, 45*time.Millisecond, 2*time.Second)
		retry.reject(404)
		a.finish(false)
	})
	t.Run("embedded-status-retry-floor", func(t *testing.T) {
		p := active("1")
		a := start(t, "--retry-base-ms=20", p)
		config(a).ok(greetingConfig(p, "2", "hello"))
		write := status(a, "1", 3, "Reconciled")
		failure := exchange{}.reject(429).response
		failure["details"] = object{"retryAfterSeconds": 1}
		begin := time.Now()
		write.ok(failure)
		retry := a.get("kai")
		checkDelay(t, begin, 970*time.Millisecond, 3*time.Second)
		retry.ok(active("3"))
		a.expect("GET", child, nil).ok(greetingConfig(p, "2", "hello"))
		status(a, "3", 3, "Reconciled").ok(active("3"))
		a.finish(false)
	})
	t.Run("exhausted", func(t *testing.T) {
		a := start(t, "--max-attempts=2 --retry-base-ms=20", active("1"))
		config(a).reject(503)
		a.get("kai").ok(active("2"))
		a.expect("GET", child, nil).reject(503)
		a.finish(true)
	})
	t.Run("isolate", func(t *testing.T) {
		p := greeting("peer", "2", "other", greetingFinalizer)
		p["status"] = greetingStatus(3, "Reconciled")
		a := start(t, "--isolate-errors", active("1"), p)
		config(a).reject(403)
		a.expect("GET", configsPath+"/peer", nil).ok(greetingConfig(p, "3", "other"))
		a.finish(false)
	})
	t.Run("watch-name-conflict-clears", func(t *testing.T) {
		a := start(t, "--watch")
		a.expect("GET", configsPath, nil).ok(snapshot("children").response)
		streams := a.scopedWatches(map[string]watchScope{"roots": {greetings, false}, "children": {configsPath, false}})
		root, changes := streams["roots"], streams["children"]
		p := active("1")
		p["status"] = greetingStatus(3, "NameConflict")
		root.sendEvent("ADDED", p)
		foreign := indexedConfig("kai", "2")
		a.expect("GET", child, nil).ok(foreign)
		// An unrelated deletion must not wake this root. Resume from that
		// cursor before publishing the name that was blocking creation.
		changes.sendEvent("DELETED", indexedConfig("other", "3"))
		close(changes.done)
		changes = a.scopedWatches(map[string]watchScope{"3": {configsPath, false}})["3"]
		changes.sendEvent("DELETED", indexedConfig("kai", "4"))
		a.get("kai").ok(p)
		a.expect("GET", child, nil).reject(404)
		operatorMutation(a, "POST", configsPath, greetingConfig(p, "", "hello")).reply(exchange{status: 201, response: greetingConfig(p, "5", "hello")})
		status(a, "1", 3, "Reconciled").ok(p)
		stopManager(a, syscall.SIGTERM, root, changes)
	})
	t.Run("watch-owned-change", func(t *testing.T) {
		a := start(t, "--watch")
		a.expect("GET", configsPath, nil).ok(snapshot("children").response)
		streams := a.scopedWatches(map[string]watchScope{"roots": {greetings, false}, "children": {configsPath, false}})
		root, changes := streams["roots"], streams["children"]
		p := active("1")
		p["status"] = greetingStatus(3, "Reconciled")
		root.sendEvent("ADDED", p)
		a.expect("GET", child, nil).ok(greetingConfig(p, "2", "hello"))
		changes.sendEvent("MODIFIED", greetingConfig(p, "3", "changed"))
		a.get("kai").ok(p)
		a.expect("GET", child, nil).ok(greetingConfig(p, "4", "newer"))
		repair(a, "4", "hello").ok(greetingConfig(p, "5", "hello"))
		changes.sendEvent("DELETED", greetingConfig(p, "6", "hello"))
		a.get("kai").ok(p)
		a.expect("GET", child, nil).reject(404)
		operatorMutation(a, "POST", configsPath, greetingConfig(p, "", "hello")).reply(exchange{status: 201, response: greetingConfig(p, "7", "hello")})
		stopManager(a, syscall.SIGTERM, root, changes)
	})
}
