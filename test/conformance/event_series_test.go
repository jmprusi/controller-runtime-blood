package conformance

import (
	"encoding/json"
	"reflect"
	"syscall"
	"testing"
	"time"
)

func TestManagerEventSeries(t *testing.T) {
	binary := clientBinary(t)
	const (
		discovery = "/apis/lab.example/v1"
		flags     = devController + informerFlags + " --record-events"
		series    = " --event-series-ms="
		long      = flags + series + "86400000"
		events    = "/apis/events.k8s.io/v1/namespaces/dev/events"
		eventName = "dev-sync-1"
	)
	begin := func(a *reconcileAPI) request {
		a.t.Helper()
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("roots"))
		return a.watch("roots")
	}
	start := func(t *testing.T, args string) (*reconcileAPI, request) {
		t.Helper()
		a := startRuntime(t, binary, "manager", args, false)
		return a, begin(a)
	}
	stored := func(rv string) object {
		return object{"apiVersion": "events.k8s.io/v1", "kind": "Event", "metadata": object{"name": eventName, "namespace": "dev", "uid": "event-uid", "resourceVersion": rv}}
	}
	post := func(a *reconcileAPI, p object) request {
		a.t.Helper()
		return a.expectEventDetails("dev-sync", "dev-sync", p, object{"type": "Normal", "action": "Patch", "reason": "Reconciled", "series": nil})
	}
	patch := func(a *reconcileAPI, rv string, count int) request {
		a.t.Helper()
		r := a.expect("PATCH", events+"/"+eventName, nil)
		body := readPatch(a.t, r.Request)
		s, _ := body["series"].(object)
		raw, _ := s["lastObservedTime"].(string)
		stamp, err := time.Parse("2006-01-02T15:04:05.000000Z", raw)
		if err != nil || time.Since(stamp).Abs() > time.Minute {
			a.t.Fatalf("invalid lastObservedTime %q", raw)
		}
		want := object{"metadata": object{"resourceVersion": rv}, "series": object{"count": float64(count), "lastObservedTime": raw}}
		if !reflect.DeepEqual(body, want) {
			a.t.Fatalf("series patch %v, want %v", body, want)
		}
		return r
	}
	repair := func(a *reconcileAPI, stream request, rv, uid string) object {
		a.t.Helper()
		p := personObject("kai", rv, object{"message": privateMessage + rv}, nil)
		if uid != "" {
			p["metadata"].(object)["uid"] = uid
		}
		stream.sendEvent("MODIFIED", p)
		a.patch("kai", rv, object{key: privateMessage + rv}).ok(p)
		return p
	}
	t.Run("successive-versions-and-replacement", func(t *testing.T) {
		a, _, metrics := observedManager(t, binary, long, true)
		stream := begin(a)
		first := post(a, repair(a, stream, "1", "root-a"))
		// Hold the sender across new reconciliations to exercise ordered
		// publication without occupying the sole worker.
		repair(a, stream, "2", "root-a")
		first.reply(exchange{status: 201, response: stored("evt1")})
		second := patch(a, "evt1", 2)
		repair(a, stream, "3", "root-a")
		second.ok(stored("evt2"))
		patch(a, "evt2", 3).ok(stored("evt3"))
		post(a, repair(a, stream, "4", "root-b")).ok(stored("other"))
		managerMetrics(t, metrics, 1, map[string]controllerSamples{"dev-sync": {ready: 1, success: 4, patches: 4, sent: 4}})
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("idle-expiry", func(t *testing.T) {
		t.Parallel()
		a, _, metrics := observedManager(t, binary, flags+series+"120", true)
		stream := begin(a)
		post(a, repair(a, stream, "1", "root")).ok(stored("evt1"))
		managerMetrics(t, metrics, 1, map[string]controllerSamples{"dev-sync": {ready: 1, success: 1, patches: 1, sent: 1}})
		time.Sleep(180 * time.Millisecond)
		post(a, repair(a, stream, "2", "root")).ok(stored("evt2"))
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("default-posts-every-time", func(t *testing.T) {
		a, r := start(t, flags)
		for _, rv := range []string{"1", "2"} {
			post(a, repair(a, r, rv, "root")).ok(stored(rv))
		}
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("missing-root-uid", func(t *testing.T) {
		a, r := start(t, long)
		for _, rv := range []string{"1", "2"} {
			repair(a, r, rv, "")
			call := a.expect("POST", events, nil)
			var body object
			if err := json.NewDecoder(call.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			ref, _ := body["regarding"].(object)
			if ref["name"] != "kai" || ref["resourceVersion"] != rv || (ref["uid"] != nil && ref["uid"] != "") {
				t.Fatalf("bad event reference %v", ref)
			}
			call.ok(stored(rv))
		}
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("distinct-reasons", func(t *testing.T) {
		const writer = "--controller=writer,lab.example/v1,Greeting,dev,greeting"
		a := startRuntime(t, binary, "manager", writer+sharedFlags+" --record-events"+series+"60000", false)
		a.discover(discovery, greetingDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("roots"))
		r := a.scopedWatches(map[string]watchScope{"roots": {greetings, false}})["roots"]
		report := func(rv, reason, note string, p object) {
			t.Helper()
			operatorMutation(a, "PATCH", greetings+"/kai/status", object{"metadata": object{"resourceVersion": rv}, "status": greetingStatus(3, reason)}).ok(p)
			a.expectEventDetails("writer", "writer", p, object{"type": "Warning", "action": "Reconcile", "reason": reason, "note": note}).ok(stored(rv))
		}
		invalid := greeting("kai", "1", nil)
		r.sendEvent("ADDED", invalid)
		report("1", "InvalidSpec", "Greeting requires spec.message", invalid)
		p := greeting("kai", "2", "hello", greetingFinalizer)
		r.sendEvent("MODIFIED", p)
		a.discover("/api/v1", coreDiscovery, greetings)
		a.expect("GET", configsPath+"/kai", nil).ok(indexedConfig("kai", "3"))
		report("2", "NameConflict", "ConfigMap is owned by another resource", p)
		stopManager(a, syscall.SIGTERM, r)
	})
	for mode, code := range map[string]int{"conflict": 409, "gone": 404, "ambiguous": 503} {
		t.Run(mode, func(t *testing.T) {
			a, _, metrics := observedManager(t, binary, long, true)
			r := begin(a)
			post(a, repair(a, r, "1", "root")).ok(stored("evt1"))
			repair(a, r, "2", "root")
			patch(a, "evt1", 2).reject(code)
			managerMetrics(t, metrics, 1, map[string]controllerSamples{"dev-sync": {ready: 1, success: 2, patches: 2, sent: 1, failed: 1}})
			post(a, repair(a, r, "3", "root")).ok(stored("evt3"))
			repair(a, r, "4", "root")
			patch(a, "evt3", 2).ok(stored("evt4"))
			stopManager(a, syscall.SIGTERM, r)
		})
	}
	for mode, corrupt := range map[string]func(object, object){
		"post-kind":      func(o, m object) { o["kind"] = "Other" },
		"post-name":      func(o, m object) { m["name"] = "../unsafe" },
		"post-uid":       func(o, m object) { delete(m, "uid") },
		"post-rv":        func(o, m object) { delete(m, "resourceVersion") },
		"post-scope":     func(o, m object) { m["namespace"] = "prod" },
		"post-series":    func(o, m object) { o["series"] = object{"count": 5} },
		"post-regarding": func(o, m object) { o["regarding"] = object{"uid": "other"} },
		"patch-rv":       func(o, m object) { m["resourceVersion"] = "evt1" },
		"patch-uid":      func(o, m object) { m["uid"] = "replacement" },
		"patch-name":     func(o, m object) { m["name"] = "other" },
		"patch-count":    func(o, m object) { o["series"] = object{"count": 9} },
		"patch-instance": func(o, m object) { o["reportingInstance"] = "another" },
	} {
		t.Run("evict-"+mode, func(t *testing.T) {
			a, r := start(t, long)
			first := post(a, repair(a, r, "1", "root"))
			reply := stored("evt2")
			corrupt(reply, reply["metadata"].(object))
			if mode[:4] == "post" {
				first.ok(reply)
			} else {
				first.ok(stored("evt1"))
				repair(a, r, "2", "root")
				patch(a, "evt1", 2).ok(reply)
			}
			post(a, repair(a, r, "3", "root")).ok(stored("evt3"))
			stopManager(a, syscall.SIGTERM, r)
		})
	}
	for name, v := range map[string]string{"zero": "0", "empty": "", "signed": "+1", "negative": "-1", "fraction": "0.5", "overflow": "86400001", "duplicate": "2" + series + "3"} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", flags+series+v, false).finish(true) })
	}
	t.Run("invalid-without-recorder", func(t *testing.T) {
		startRuntime(t, binary, "manager", devController+informerFlags+series+"1", false).finish(true)
	})
}
