package conformance

import (
	"encoding/json"
	"reflect"
	"syscall"
	"testing"
	"time"
)

func TestManagerEventBatch(t *testing.T) {
	binary := clientBinary(t)
	const (
		record = devController + informerFlags + " --record-events"
		flags  = record + " --event-series-ms=60000"
		batch  = " --event-batch-ms="
		events = "/apis/events.k8s.io/v1/namespaces/dev/events"
	)
	start := func(t *testing.T, window string) (*reconcileAPI, request, string) {
		t.Helper()
		a, _, metrics := observedManager(t, binary, flags+batch+window, true)
		a.discover("/apis/lab.example/v1", groupDiscovery, people)
		a.page("").ok(personList("roots"))
		return a, a.watch("roots"), metrics
	}
	event := func(name, rv string) object {
		return object{"apiVersion": "events.k8s.io/v1", "kind": "Event", "metadata": object{"name": "event-" + name, "namespace": "dev", "uid": "uid-" + name, "resourceVersion": rv}}
	}
	repair := func(a *reconcileAPI, r request, name, rv string) object {
		a.t.Helper()
		p := personObject(name, rv, object{"message": privateMessage + rv}, nil)
		if name != "anonymous" {
			p["metadata"].(object)["uid"] = "root-" + name
		}
		r.sendEvent("MODIFIED", p)
		a.patch(name, rv, object{key: privateMessage + rv}).ok(p)
		return p
	}
	post := func(a *reconcileAPI, r request, name, rv string) {
		a.t.Helper()
		p := repair(a, r, name, rv)
		a.expectEvent("dev-sync", "dev-sync", p).ok(event(name, rv))
	}
	patch := func(a *reconcileAPI, name, rv string, count int) (request, time.Time) {
		a.t.Helper()
		r := a.expect("PATCH", events+"/event-"+name, nil)
		body := readPatch(a.t, r.Request)
		series, _ := body["series"].(object)
		raw, _ := series["lastObservedTime"].(string)
		stamp, err := time.Parse("2006-01-02T15:04:05.000000Z", raw)
		want := object{"metadata": object{"resourceVersion": rv}, "series": object{"count": float64(count), "lastObservedTime": raw}}
		if err != nil || time.Since(stamp).Abs() > time.Minute || !reflect.DeepEqual(body, want) {
			a.t.Fatalf("batch patch %v, want %v", body, want)
		}
		return r, stamp
	}
	prime := func(a *reconcileAPI, r request) {
		a.t.Helper()
		post(a, r, "kai", "1")
		repair(a, r, "kai", "2")
		second, _ := patch(a, "kai", "1", 2)
		second.ok(event("kai", "2"))
	}
	t.Run("fixed-window", func(t *testing.T) {
		t.Parallel()
		a, r, metrics := start(t, "900")
		prime(a, r)
		begin := time.Now()
		repair(a, r, "kai", "3")
		// A separate object's POST must not wait behind this series.
		post(a, r, "other", "1")
		checkDelay(t, begin, 0, 500*time.Millisecond)
		time.Sleep(500 * time.Millisecond)
		repair(a, r, "kai", "4")
		last := time.Now()
		repair(a, r, "kai", "5")
		managerMetrics(t, metrics, 1, map[string]controllerSamples{"dev-sync": {ready: 1, success: 6, patches: 6, sent: 3}})
		flushed, stamp := patch(a, "kai", "2", 5)
		checkDelay(t, begin, 810*time.Millisecond, 1200*time.Millisecond)
		if stamp.Before(last.Add(-time.Millisecond)) || time.Since(stamp) < 100*time.Millisecond {
			t.Fatalf("expected latest enqueue timestamp, got %v", stamp)
		}
		flushed.ok(event("kai", "5"))
		managerMetrics(t, metrics, 1, map[string]controllerSamples{"dev-sync": {ready: 1, success: 6, patches: 6, sent: 4}})
		stopManager(a, syscall.SIGTERM, r)
	})
	for _, mode := range []string{"next-window", "stale-ack", "conflict"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			a, r, metrics := start(t, "240")
			prime(a, r)
			repair(a, r, "kai", "3")
			repair(a, r, "kai", "4")
			flushed, _ := patch(a, "kai", "2", 4)
			switch mode {
			case "next-window":
				flushed.ok(event("kai", "4"))
				begin := time.Now()
				repair(a, r, "kai", "5")
				next, _ := patch(a, "kai", "4", 5)
				checkDelay(t, begin, 190*time.Millisecond, time.Second)
				next.ok(event("kai", "5"))
			case "stale-ack":
				ack := event("kai", "4")
				ack["metadata"].(object)["uid"] = "replaced"
				flushed.ok(ack)
				post(a, r, "kai", "5")
			case "conflict":
				flushed.reject(409)
				managerMetrics(t, metrics, 1, map[string]controllerSamples{"dev-sync": {ready: 1, success: 4, patches: 4, sent: 2, failed: 1}})
				post(a, r, "kai", "5")
			}
			stopManager(a, syscall.SIGTERM, r)
		})
	}
	t.Run("anonymous", func(t *testing.T) {
		a, r, _ := start(t, "3000")
		for _, rv := range []string{"1", "2", "3"} {
			repair(a, r, "anonymous", rv)
			call := a.expect("POST", events, nil)
			var body object
			if err := json.NewDecoder(call.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			ref, _ := body["regarding"].(object)
			if ref["name"] != "anonymous" || ref["resourceVersion"] != rv || body["series"] != nil {
				t.Fatalf("unexpected anonymous event %v", body)
			}
			call.ok(event("anonymous", rv))
		}
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("signal", func(t *testing.T) {
		a, r, metrics := start(t, "60000")
		prime(a, r)
		repair(a, r, "kai", "3")
		managerMetrics(t, metrics, 1, map[string]controllerSamples{"dev-sync": {ready: 1, success: 3, patches: 3, sent: 2}})
		stopManager(a, syscall.SIGINT, r)
	})
	for name, invalid := range map[string]string{
		"without-series": record + batch + "1", "without-recorder": devController + informerFlags + " --event-series-ms=2" + batch + "1",
		"duplicate": flags + batch + "1" + batch + "1", "empty": flags + batch, "zero": flags + batch + "0",
		"sign": flags + batch + "+1", "negative": flags + batch + "-1", "fraction": flags + batch + "1.5", "beyond-series": flags + batch + "60001",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", invalid, false).finish(true) })
	}
}
