package conformance

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	assignmentPath      = "/apis/lab.example/v1/namespaces/dev/shardassignments"
	assignmentDiscovery = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"lab.example/v1","resources":[{"name":"shardassignments","kind":"ShardAssignment","namespaced":true}]}`
)

func assignmentRoot(name, rv string, target, shard any) object {
	return object{"apiVersion": personVersion, "kind": "ShardAssignment", "metadata": object{"name": name, "namespace": "dev", "uid": "assignment-" + name, "resourceVersion": rv}, "spec": object{"target": target, "shard": shard}}
}

func assignmentList(rv string, rows ...object) object {
	page := snapshot(rv, rows...).response
	page["apiVersion"], page["kind"] = personVersion, "ShardAssignmentList"
	return page
}

// A projected key can become ready as soon as the root snapshot is complete.
// Permit the watch and target lookup in either order, but no root GET.
func assignmentBootstrap(a *reconcileAPI, rv, target string, discover bool) (request, request) {
	a.t.Helper()
	var stream, lookup request
	for stream.Request == nil || lookup.Request == nil {
		r := a.receive("GET", "assignment watch or target")
		if r.Method != "GET" {
			a.t.Fatalf("unexpected %s %s", r.Method, r.URL)
		}
		switch {
		case r.URL.Path == assignmentPath && stream.Request == nil:
			a.checkRequest(r, url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {rv}})
			r.ResponseWriter.(http.Flusher).Flush()
			stream = r
		case r.URL.Path == "/api/v1" && discover:
			a.checkRequest(r, nil)
			io.WriteString(r.ResponseWriter, coreDiscovery)
			close(r.done)
			discover = false
		case r.URL.Path == configsPath+"/"+target && !discover && lookup.Request == nil:
			a.checkRequest(r, nil)
			lookup = r
		default:
			a.t.Fatalf("unexpected GET %s", r.URL)
		}
	}
	return stream, lookup
}

func TestAssignments(t *testing.T) {
	binary := clientBinary(t)
	const discovery = "/apis/lab.example/v1"
	start := func(t *testing.T, opts string, secure bool) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "assignments", "dev --watch "+opts, secure)
		a.discover(discovery, assignmentDiscovery, configsPath)
		return a
	}
	watch := func(a *reconcileAPI, rv string) request {
		a.t.Helper()
		return a.scopedWatches(map[string]watchScope{rv: {assignmentPath, false}})[rv]
	}
	empty := func(t *testing.T, opts string) (*reconcileAPI, request) {
		t.Helper()
		a := start(t, opts, false)
		a.expect("GET", assignmentPath, nil).ok(assignmentList("start"))
		return a, watch(a, "start")
	}
	config := func(name, rv string, data any) object {
		cm := indexedConfig(name, rv)
		cm["data"] = data
		return cm
	}
	patch := func(a *reconcileAPI, name, rv, shard string) request {
		a.t.Helper()
		return operatorMutation(a, "PATCH", configsPath+"/"+name, object{"metadata": object{"resourceVersion": rv}, "data": object{"shard-" + shard: "ready"}})
	}
	quiet := func(a *reconcileAPI) {
		a.t.Helper()
		select {
		case got := <-a.requests:
			a.t.Fatalf("unexpected %s %s", got.Method, got.URL)
		case <-a.exited:
			a.t.Fatalf("assignments stopped: %s", a.output)
		case <-time.After(180 * time.Millisecond):
		}
	}
	t.Run("initial-and-live", func(t *testing.T) {
		a := start(t, "", true)
		a.expect("GET", assignmentPath, nil).ok(assignmentList("start", assignmentRoot("task", "1", "app.config", 0)))
		w, get := assignmentBootstrap(a, "start", "app.config", true)
		get.ok(config("app.config", "current", object{"shard-0": "old", "keep": "mine"}))
		patch(a, "app.config", "current", "0").ok(config("app.config", "next", object{"shard-0": "ready", "keep": "mine"}))
		w.sendEvent("MODIFIED", assignmentRoot("task", "2", "second", int64(9223372036854775807)))
		a.get("second").ok(indexedConfig("second", "new"))
		patch(a, "second", "new", "9223372036854775807").ok(config("second", "done", object{"shard-9223372036854775807": "ready"}))
		w.sendEvent("DELETED", assignmentRoot("task", "3", "second", 1))
		w.sendEvent("ADDED", assignmentRoot("done", "4", "current", 17))
		a.get("current").ok(config("current", "newer", object{"shard-17": "ready"}))
		quiet(a)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("null-data", func(t *testing.T) {
		a, w := empty(t, "")
		w.sendEvent("ADDED", assignmentRoot("first", "1", "blank", 3))
		a.discover("/api/v1", coreDiscovery, configsPath)
		// Kubernetes may return data:null for an empty ConfigMap. It has
		// no sibling keys to preserve, and still needs an optimistic write.
		a.get("blank").ok(config("blank", "initial", nil))
		patch(a, "blank", "initial", "3").ok(config("blank", "done", object{"shard-3": "ready"}))
		quiet(a)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("coalesce-distinct-roots", func(t *testing.T) {
		a, w := empty(t, "")
		w.sendEvent("ADDED", assignmentRoot("first", "1", "shared", 9))
		a.discover("/api/v1", coreDiscovery, configsPath)
		held := a.get("shared")
		for i := 2; i <= 8; i++ {
			id := strconv.Itoa(i)
			w.sendEvent("ADDED", assignmentRoot("task-"+id, id, "shared", 9))
		}
		// The resumed cursor puts all observations before the held GET's
		// completion. The typed queue owes exactly one dirty follow-up.
		close(w.done)
		w = watch(a, "8")
		held.ok(config("shared", "one", object{"shard-9": "ready"}))
		a.get("shared").ok(config("shared", "two", nil))
		patch(a, "shared", "two", "9").ok(config("shared", "three", object{"shard-9": "ready"}))
		quiet(a)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("concurrent-precise-shards", func(t *testing.T) {
		a, w := empty(t, "--workers=2")
		// Adjacent integers above float64's exact range must form distinct
		// keys, even when both refer to the same ConfigMap.
		for _, id := range []string{"9007199254740992", "9007199254740993"} {
			w.sendEvent("ADDED", assignmentRoot("task-"+id, id, "same", json.Number(id)))
		}
		var reads []request
		discoveries := 0
		for len(reads) < 2 {
			r := a.receive("GET", "concurrent target reads")
			a.checkRequest(r, nil)
			if r.Method != "GET" {
				t.Fatalf("unexpected %s %s", r.Method, r.URL)
			}
			if r.URL.Path == "/api/v1" && discoveries < 2 {
				discoveries++
				io.WriteString(r.ResponseWriter, coreDiscovery)
				close(r.done)
			} else if r.URL.Path == configsPath+"/same" && discoveries > 0 {
				reads = append(reads, r)
			} else {
				t.Fatalf("unexpected GET %s", r.URL)
			}
		}
		for _, r := range reads {
			r.ok(indexedConfig("same", "opaque"))
		}
		pending := map[string]bool{"shard-9007199254740992": true, "shard-9007199254740993": true}
		for range 2 {
			r := a.expect("PATCH", configsPath+"/same", nil)
			body := readPatch(t, r.Request)
			meta, _ := body["metadata"].(object)
			data, _ := body["data"].(object)
			if len(body) != 2 || len(meta) != 1 || meta["resourceVersion"] != "opaque" || len(data) != 1 {
				t.Fatalf("invalid conditional patch %v", body)
			}
			for k, v := range data {
				if !pending[k] || v != "ready" {
					t.Fatalf("invalid or duplicate shard %v", data)
				}
				delete(pending, k)
			}
			r.ok(config("same", "stored", data))
		}
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("conflict", func(t *testing.T) {
		a, w := empty(t, "--retry-base-ms=20")
		w.sendEvent("ADDED", assignmentRoot("task", "1", "cm", 12))
		a.discover("/api/v1", coreDiscovery, configsPath)
		a.get("cm").ok(indexedConfig("cm", "old"))
		patch(a, "cm", "old", "12").reject(409)
		a.get("cm").ok(config("cm", "new", object{"other": "keep"}))
		patch(a, "cm", "new", "12").ok(config("cm", "done", object{"shard-12": "ready"}))
		quiet(a)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("isolation-and-budget", func(t *testing.T) {
		t.Parallel()
		a, w := empty(t, "--retry-base-ms=20 --retry-max-ms=20")
		w.sendEvent("ADDED", assignmentRoot("missing", "1", "absent", 1))
		a.discover("/api/v1", coreDiscovery, configsPath)
		a.get("absent").reject(404)
		w.sendEvent("ADDED", assignmentRoot("denied", "2", "denied", 2))
		a.get("denied").reject(403)
		w.sendEvent("ADDED", assignmentRoot("broken", "3", "bad-data", 3))
		a.get("bad-data").ok(config("bad-data", "old", object{"unrelated": 11}))
		w.sendEvent("ADDED", assignmentRoot("retired", "4", "terminating", 4))
		deleting := indexedConfig("terminating", "cm")
		deleting["metadata"].(object)["deletionTimestamp"] = oldTime
		a.get("terminating").ok(deleting)
		w.sendEvent("ADDED", assignmentRoot("transient", "5", "failed", 5))
		for range 3 {
			a.get("failed").reject(503)
		}
		quiet(a)
		w.sendEvent("ADDED", assignmentRoot("peer", "6", "new", 6))
		a.get("new").ok(indexedConfig("new", "r"))
		patch(a, "new", "r", "6").ok(config("new", "done", object{"shard-6": "ready"}))
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("invalid-projections", func(t *testing.T) {
		a, w := empty(t, "")
		seq := 0
		send := func(target, shard any, edit func(object)) {
			seq++
			id := strconv.Itoa(seq)
			root := assignmentRoot("bad-"+id, id, target, shard)
			if edit != nil {
				edit(root)
			}
			w.sendEvent("ADDED", root)
		}
		for _, id := range []any{nil, "12", false, -1, json.Number("-0"), json.Number("1e1"), json.Number("1.0"), json.Number("9223372036854775808")} {
			send("cm", id, nil)
		}
		for _, target := range []any{nil, 15, "", "dev/name", "BadName", "a..b"} {
			send(target, 3, nil)
		}
		send("cm", 2, func(root object) { delete(root["metadata"].(object), "uid") })
		send("cm", 2, func(root object) { root["metadata"].(object)["deletionTimestamp"] = oldTime })
		send("cm", 2, func(root object) { delete(root, "spec") })
		close(w.done)
		w = watch(a, strconv.Itoa(seq))
		w.sendEvent("ADDED", assignmentRoot("peer", "next", "after-invalid", 8))
		a.discover("/api/v1", coreDiscovery, configsPath)
		a.get("after-invalid").reject(404)
		quiet(a)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("expiry-rebind-and-removal", func(t *testing.T) {
		a, w := empty(t, "")
		w.sendEvent("ADDED", assignmentRoot("old", "1", "removed", 1))
		a.discover("/api/v1", coreDiscovery, configsPath)
		a.get("removed").reject(404)
		w.sendEvent("ADDED", assignmentRoot("move", "2", "previous", 2))
		a.get("previous").reject(404)
		w.sendEvent("ERROR", exchange{}.reject(410).response)
		close(w.done)
		a.expect("GET", assignmentPath, nil).ok(assignmentList("fresh", assignmentRoot("move", "3", "current", 3)))
		resumed, lookup := assignmentBootstrap(a, "fresh", "current", false)
		lookup.ok(indexedConfig("current", "now"))
		patch(a, "current", "now", "3").ok(config("current", "done", object{"shard-3": "ready"}))
		resumed.sendEvent("DELETED", assignmentRoot("move", "4", "current", 3))
		close(resumed.done)
		w = watch(a, "4")
		quiet(a)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("leader-and-cancel", func(t *testing.T) {
		flags := strings.TrimPrefix(electionArgs, devController+" --watch ")
		a := start(t, flags, false)
		a.leaseGet().reject(404)
		create, lease := a.leaseWrite("", "elected", 15, 0, "")
		create.reply(exchange{status: 201, response: lease})
		a.expect("GET", assignmentPath, nil).ok(assignmentList("start"))
		w := watch(a, "start")
		w.sendEvent("ADDED", assignmentRoot("task", "1", "busy", 7))
		a.discover("/api/v1", coreDiscovery, configsPath)
		held := a.get("busy")
		stopManager(a, syscall.SIGTERM, w, held)
	})
	for name, args := range map[string]string{
		"one-shot": "dev", "wildcard": "* --watch", "selected": "dev+qa --watch", "cluster": "- --watch",
		"duplicate": "dev --watch --watch", "workers": "dev --watch --workers=0",
		"verify": "dev --watch --verify-after-ms=10", "timeout": "dev --watch --reconcile-timeout-ms=0",
		"controller": "dev --watch " + devController, "metadata": "dev --watch --metadata-only",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "assignments", args, false).finish(true) })
	}
}
