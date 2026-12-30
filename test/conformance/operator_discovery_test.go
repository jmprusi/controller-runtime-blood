package conformance

import (
	"strings"
	"syscall"
	"testing"
)

func TestOperatorDiscoveryRefresh(t *testing.T) {
	binary := clientBinary(t)
	const (
		endpoint = "/apis/lab.example/v1"
		flags    = "dev --refresh-discovery --max-attempts=1"
		noStatus = greetingResources + `]}`
		status   = `,{"name":"greetings/status","kind":"Greeting","namespaced":true}`
	)
	start := func(t *testing.T, resources string, roots ...object) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "operator", flags, false)
		a.discover(endpoint, resources, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("roots", roots...))
		return a
	}
	report := func(a *reconcileAPI, path, rv, reason string) request {
		a.t.Helper()
		return operatorMutation(a, "PATCH", path+"/status", object{"metadata": object{"resourceVersion": rv}, "status": greetingStatus(3, reason)})
	}
	t.Run("refresh-before-finalizer", func(t *testing.T) {
		p := greeting("kai", "1", "hello")
		a := start(t, noStatus, p)
		a.discover(endpoint, greetingDiscovery, greetings)
		live := greeting("kai", "2", "hello", greetingFinalizer)
		operatorMutation(a, "PATCH", greetings+"/kai", object{"metadata": object{"resourceVersion": "1", "finalizers": []string{greetingFinalizer}}}).ok(live)
		a.get("kai").ok(live)
		a.discover("/api/v1", coreDiscovery, greetings)
		// A 404 for a specific child goes directly to create.
		a.expect("GET", configsPath+"/kai", nil).reject(404)
		operatorMutation(a, "POST", configsPath, greetingConfig(live, "", "hello")).reply(exchange{status: 201, response: greetingConfig(live, "3", "hello")})
		report(a, greetings+"/kai", "2", "Reconciled").ok(live)
		a.finish(false)
	})
	t.Run("cached-across-keys", func(t *testing.T) {
		x, y := greeting("first", "1", nil), greeting("second", "2", nil)
		a := start(t, noStatus, x, y)
		a.discover(endpoint, greetingDiscovery, greetings)
		report(a, greetings+"/first", "1", "InvalidSpec").ok(x)
		report(a, greetings+"/second", "2", "InvalidSpec").ok(y)
		a.finish(false)
	})
	t.Run("watch-stays-bound", func(t *testing.T) {
		a := startRuntime(t, binary, "operator", flags+" --watch", false)
		a.discover(endpoint, noStatus, greetings)
		a.discover("/api/v1", coreDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("roots"))
		a.expect("GET", configsPath, nil).ok(snapshot("items").response)
		streams := a.scopedWatches(map[string]watchScope{"roots": {greetings, false}, "items": {configsPath, false}})
		r := streams["roots"]
		p := greeting("kai", "1", nil)
		r.sendEvent("ADDED", p)
		// The worker resolves operations through the new mapping. Its
		// informer's existing collection stays bound across relists.
		a.discover(endpoint, strings.ReplaceAll(greetingDiscovery, "greetings", "salutations"), greetings)
		report(a, strings.Replace(greetings, "greetings", "salutations", 1)+"/kai", "1", "InvalidSpec").ok(p)
		r.sendEvent("ERROR", exchange{}.reject(410).response)
		close(r.done)
		a.expect("GET", greetings, nil).ok(greetingList("fresh", p))
		again := a.scopedWatches(map[string]watchScope{"fresh": {greetings, false}})["fresh"]
		stopManager(a, syscall.SIGTERM, again, streams["items"])
	})
	t.Run("uncached-kind-miss", func(t *testing.T) {
		a := start(t, greetingDiscovery, greeting("kai", "1", "hello", greetingFinalizer))
		a.discover("/api/v1", `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[]}`, greetings)
		a.finish(true)
	})
	t.Run("still-missing", func(t *testing.T) {
		a := start(t, noStatus, greeting("kai", "1", "hello"))
		a.discover(endpoint, noStatus, greetings)
		a.finish(true)
	})
	t.Run("refresh-forbidden", func(t *testing.T) {
		a := start(t, noStatus, greeting("kai", "1", "hello"))
		a.expect("GET", endpoint, nil).reject(403)
		a.failed("403")
	})
	t.Run("cleanup-does-not-need-status", func(t *testing.T) {
		p := greeting("kai", "1", nil, greetingFinalizer)
		p["metadata"].(object)["deletionTimestamp"] = deletingAt
		a := start(t, noStatus, p)
		a.discover("/api/v1", coreDiscovery, greetings)
		a.expect("GET", configsPath+"/kai", nil).reject(404)
		operatorMutation(a, "PATCH", greetings+"/kai", object{"metadata": object{"resourceVersion": "1", "finalizers": []string{}}}).ok(p)
		a.finish(false)
	})
	for name, resource := range map[string]string{
		"ambiguous": status + status, "scope": strings.Replace(status, "true", "false", 1),
		"kind":  strings.Replace(status, "Greeting", "Other", 1),
		"verbs": strings.TrimSuffix(status, "}") + `,"verbs":["get"]}`,
	} {
		t.Run("no-refresh-"+name, func(t *testing.T) {
			a := start(t, greetingResources+resource+`]}`, greeting("kai", "1", "hello"))
			a.finish(true)
		})
	}
	for name, extra := range map[string]string{"duplicate": " --refresh-discovery", "assigned": "=true"} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "operator", "dev --refresh-discovery"+extra, false).finish(true)
		})
	}
}
