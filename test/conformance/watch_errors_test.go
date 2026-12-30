package conformance

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/url"
	"syscall"
	"testing"
	"time"
)

// A report describes a physical WATCH attempt, independent of how many
// controllers receive its events. Never include a selector or opaque cursor.
func TestWatchErrors(t *testing.T) {
	binary := clientBinary(t)
	const (
		flag      = "--log-watch-errors"
		discovery = "/apis/lab.example/v1"
		cursor    = privateLogValue + "+/="
	)
	failure := object{"event": "failure"}
	report := func(version, kind, namespace string, code int, action string) object {
		return object{"event": "watch-error", "apiVersion": version, "kind": kind, "namespace": namespace, "code": code, "action": action}
	}
	root := func(code int, action string) object { return report(personVersion, "Person", "dev", code, action) }
	status := func(code int) object {
		s := exchange{}.reject(code).response
		s["message"] = privateLogValue
		return s
	}
	check := func(a *reconcileAPI, want ...object) {
		a.t.Helper()
		if len(want) == 0 {
			if len(a.output) > 0 {
				a.t.Fatal("unexpected output for a clean or disabled watch")
			}
			return
		}
		lines := bytes.Split(a.output, []byte{'\n'})
		if len(lines) != len(want)+1 || len(lines[len(lines)-1]) != 0 {
			a.t.Fatalf("got %d watch log lines, expected %d", len(lines)-1, len(want))
		}
		for i, record := range want {
			b, err := json.Marshal(record)
			if err != nil {
				a.t.Fatal(err)
			}
			checkClientJSON(a.t, lines[i], string(b))
		}
	}
	start := func(t *testing.T, flags string, options ...string) *reconcileAPI {
		t.Helper()
		a := startLogged(t, binary, "manager", devController+flags, options...)
		a.discover(discovery, groupDiscovery, people)
		return a
	}
	for mode, flags := range map[string]string{"shared": sharedFlags, "independent": informerFlags} {
		t.Run(mode+"-exhaustion", func(t *testing.T) {
			t.Parallel()
			a := start(t, flags, flag)
			a.page("").ok(personList(cursor))
			a.watch(cursor).reject(503)
			second := a.watch(cursor)
			second.sendEvent("ERROR", status(429))
			close(second.done)
			a.watch(cursor).reject(503)
			a.finish(true)
			check(a, root(503, "retry"), root(429, "retry"), root(503, "stop"), failure)
		})
		t.Run(mode+"-normal-eof", func(t *testing.T) {
			a := start(t, flags, flag)
			a.page("").ok(personList("start"))
			w := a.watch("start")
			w.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"resourceVersion": cursor}})
			close(w.done)
			next := a.watch(cursor)
			stopManager(a, syscall.SIGTERM, next)
			check(a)
		})
	}
	t.Run("shared-feed-reports-once", func(t *testing.T) {
		a := start(t, " "+ownerController+sharedFlags, flag)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList(cursor))
		w := a.watch(cursor)
		w.sendEvent("ERROR", status(410))
		close(w.done)
		a.page("").ok(personList("fresh"))
		a.watch("fresh").reply(exchange{status: 403, response: status(403)})
		a.finish(true)
		check(a, root(410, "relist"), root(403, "stop"), failure)
	})
	t.Run("http-code-precedes-embedded-code", func(t *testing.T) {
		a := start(t, sharedFlags, flag)
		a.page("").ok(personList(cursor))
		a.watch(cursor).reply(exchange{status: 403, response: status(429)})
		a.finish(true)
		check(a, root(403, "stop"), failure)
	})
	t.Run("malformed", func(t *testing.T) {
		a := start(t, sharedFlags, flag)
		a.page("").ok(personList(cursor))
		w := a.watch(cursor)
		w.sendEvent("ADDED", object{"kind": "Person", "apiVersion": personVersion, "secret": privateLogValue})
		close(w.done)
		a.finish(true)
		check(a, root(0, "stop"), failure)
	})
	t.Run("transport", func(t *testing.T) {
		a := start(t, informerFlags, flag)
		page := a.page("")
		page.ResponseWriter.Header().Set("Connection", "close")
		page.ok(personList(cursor))
		w := a.watch(cursor)
		conn, _, err := w.ResponseWriter.(http.Hijacker).Hijack()
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
		close(w.done)
		stopManager(a, syscall.SIGTERM, a.watch(cursor))
		check(a, root(0, "retry"))
	})
	for _, stage := range []string{"discovery", "list"} {
		t.Run("no-watch-"+stage, func(t *testing.T) {
			a := startLogged(t, binary, "manager", devController+sharedFlags, flag)
			if stage == "discovery" {
				a.expect("GET", discovery, nil).reject(403)
			} else {
				a.discover(discovery, groupDiscovery, people)
				a.page("").reject(403)
			}
			a.finish(true)
			check(a, failure)
		})
	}
	t.Run("selected-shard", func(t *testing.T) {
		a := startLogged(t, binary, "manager", "--controller=sync,lab.example/v1,Person,dev+prod,message"+sharedFlags, flag)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("dev-rv"))
		scopedPeople(a, "prod").page("").ok(personList(cursor))
		streams := a.scopedWatches(map[string]watchScope{"dev-rv": {people, true}, cursor: {prodPeople, true}})
		prod := streams[cursor]
		prod.sendEvent("ERROR", status(429))
		close(prod.done)
		stopManager(a, syscall.SIGTERM, streams["dev-rv"], scopedPeople(a, "prod").watch(cursor))
		check(a, report(personVersion, "Person", "prod", 429, "retry"))
	})
	t.Run("dynamic", func(t *testing.T) {
		a := start(t, sharedFlags+watchValueFlag, flag)
		a.page("").ok(personList("root"))
		w := a.watch("root")
		p := indexedPerson("kai", "1", "site")
		w.sendEvent("ADDED", p)
		a.discover("/api/v1", coreDiscovery, people)
		a.expect("GET", configsPath, nil).ok(snapshot(cursor, dynamicConfig("site", "2", "primary")).response)
		dep := dynamicSynced(a, configsPath, cursor, p)
		a.patch("kai", "1", object{key: "primary"}).ok(p)
		dep.sendEvent("ERROR", status(503))
		close(dep.done)
		next := a.scopedWatches(map[string]watchScope{cursor: {configsPath, false}})[cursor]
		stopManager(a, syscall.SIGTERM, w, next)
		check(a, report("v1", "ConfigMap", "dev", 503, "retry"))
	})
	for mode, code := range map[string]int{"unsupported": 422, "missing-boundary": 0} {
		t.Run("watch-list-"+mode, func(t *testing.T) {
			a := start(t, sharedFlags+" --watch-list", flag)
			w := a.expect("GET", people, url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "sendInitialEvents": {"true"}, "resourceVersionMatch": {"NotOlderThan"}, "labelSelector": {label + "=true"}})
			if code == 0 {
				w.sendEvent("ADDED", ownerRoot("unpublished"))
				close(w.done)
			} else {
				w.reject(code)
			}
			a.page("").ok(personList(cursor))
			stopManager(a, syscall.SIGTERM, a.watch(cursor))
			check(a, root(code, "relist"))
		})
	}
	t.Run("operator-wildcard-child", func(t *testing.T) {
		a := startLogged(t, binary, "operator", "* --watch", flag)
		a.discover(discovery, greetingDiscovery, allGreetings)
		a.discover("/api/v1", coreDiscovery, allGreetings)
		a.expect("GET", allGreetings, nil).ok(greetingList("roots"))
		a.expect("GET", allConfigs, nil).ok(snapshot(cursor).response)
		watches := a.scopedWatches(map[string]watchScope{"roots": {allGreetings, false}, cursor: {allConfigs, false}})
		cm := watches[cursor]
		cm.sendEvent("ERROR", status(403))
		close(cm.done)
		a.finish(true)
		disconnected(t, watches["roots"])
		check(a, report("v1", "ConfigMap", "*", 403, "stop"), failure)
	})
	t.Run("assignments", func(t *testing.T) {
		a := startLogged(t, binary, "assignments", "dev --watch", flag)
		a.discover(discovery, assignmentDiscovery, assignmentPath)
		a.expect("GET", assignmentPath, nil).ok(assignmentList(cursor))
		a.expect("GET", assignmentPath, url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {cursor}}).reject(403)
		a.finish(true)
		check(a, report(personVersion, "ShardAssignment", "dev", 403, "stop"), failure)
	})
	t.Run("cluster", func(t *testing.T) {
		a := startLogged(t, binary, "manager", "--controller=reader,v1,Namespace,-,requests"+sharedFlags, flag)
		a.discover("/api/v1", coreDiscovery, namespaces)
		a.expect("GET", namespaces, nil).ok(object{"apiVersion": "v1", "kind": "NamespaceList", "metadata": object{"resourceVersion": cursor}, "items": []object{}})
		a.expect("GET", namespaces, url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {cursor}}).reject(403)
		a.finish(true)
		check(a, report("v1", "Namespace", "", 403, "stop"), failure)
	})
	t.Run("combined", func(t *testing.T) {
		slot := loopback(t)
		addr := slot.Addr().String()
		slot.Close()
		a := start(t, sharedFlags, flag, "--log-reconciles", "--log-field=pool=tasks", metricsFlag+addr)
		a.page("").ok(personList(cursor))
		w := a.watch(cursor)
		w.sendEvent("ADDED", personObject("kai", "1", object{"message": privateLogValue}, nil))
		held := a.patch("kai", "1", object{key: privateLogValue})
		w.sendEvent("ERROR", status(503))
		close(w.done)
		next := a.watch("1")
		held.ok(ownerRoot("kai"))
		managerMetrics(t, addr, 1, map[string]controllerSamples{"dev-sync": {ready: 1, success: 1, patches: 1}})
		stopManager(a, syscall.SIGTERM, next)
		// Seeing the resumed stream before releasing the held worker gives a
		// strict ordering across the watch and reconcile log producers.
		lines := bytes.Split(a.output, []byte{'\n'})
		if len(lines) != 4 {
			t.Fatalf("expected three interleaved records, got %d", len(lines)-1)
		}
		var first, last object
		if json.Unmarshal(lines[0], &first) != nil || json.Unmarshal(lines[2], &last) != nil {
			t.Fatal("expected JSON logs")
		}
		id, _ := first["reconcileID"].(string)
		elapsed, _ := last["elapsedNanos"].(float64)
		if id == "" || elapsed < float64(75*time.Millisecond) {
			t.Fatal("invalid held attempt metadata")
		}
		rec := func(event string) object {
			return object{"event": event, "controller": "dev-sync", "namespace": "dev", "name": "kai", "reconcileID": id, "fields": object{"pool": "tasks"}}
		}
		finish := rec("finish")
		finish["result"], finish["timedOut"], finish["terminal"], finish["elapsedNanos"] = "success", false, false, int64(elapsed)
		check(a, rec("start"), root(503, "retry"), finish)
	})
	t.Run("disabled", func(t *testing.T) {
		a := start(t, sharedFlags)
		a.page("").ok(personList(cursor))
		a.watch(cursor).reject(429)
		stopManager(a, syscall.SIGTERM, a.watch(cursor))
		check(a)
	})
	for name, options := range map[string][]string{
		"duplicate": {"--watch", flag, flag}, "no-watch": {flag}, "assigned": {"--watch", flag + "=true"}, "field-only": {"--watch", flag, "--log-field=pool=dev"},
	} {
		t.Run("reject-"+name, func(t *testing.T) { startLogged(t, binary, "manager", devController, options...).finish(true) })
	}
	t.Run("reject-requests", func(t *testing.T) {
		startLogged(t, binary, "requests", personVersion+" Person dev --watch", flag).finish(true)
	})
}
