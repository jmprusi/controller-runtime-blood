package conformance

import (
	"encoding/json"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"
)

// API tokens gate ordinary wire attempts, including discovery, pagination,
// retries and writes. They are separate from the per-controller dispatch
// limit. Use a one-second refill interval and measure cumulative times,
// without depending on which worker wins a token.
func TestAPIRateLimit(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope     = personVersion + " Person dev"
		discovery = "/apis/lab.example/v1"
		single    = " --api-qps=1"
		maximum   = " --api-burst=100000 --api-qps=100000"
		client    = "get lab.example/v1 Person --namespace=dev --name=kai"
	)
	t.Run("client-discovery-and-get", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "client", client+single, false)
		a.discover(discovery, groupDiscovery, people)
		begin := time.Now()
		read := a.get("kai")
		checkDelay(t, begin, 750*time.Millisecond, 3*time.Second)
		read.ok(ownerRoot("kai"))
		a.finish(false)
	})
	t.Run("pages-and-watch-resume", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", devController+" --watch"+single, false)
		a.discover(discovery, groupDiscovery, people)
		begin := time.Now()
		first := personList("start")
		first["metadata"].(object)["continue"] = "page+/="
		a.page("").ok(first)
		second := a.page("page+/=")
		checkDelay(t, begin, 1700*time.Millisecond, 4*time.Second)
		// Five stream starts (including reconnections) cannot spend five
		// more tokens. Ordinary GETs above did each require one.
		begin = time.Now()
		second.ok(personList("start"))
		for range 4 {
			stream := a.watch("start")
			stream.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"resourceVersion": "start"}})
			close(stream.done)
		}
		stream := a.watch("start")
		checkDelay(t, begin, 0, 2*time.Second)
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("streaming-initial-list", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", devController+sharedFlags+" --watch-list"+single, false)
		a.discover(discovery, groupDiscovery, people)
		begin := time.Now()
		stream := a.expect("GET", people, url.Values{
			"watch": {"true"}, "allowWatchBookmarks": {"true"}, "sendInitialEvents": {"true"},
			"resourceVersionMatch": {"NotOlderThan"}, "labelSelector": {label + "=true"},
		})
		checkDelay(t, begin, 0, 850*time.Millisecond)
		stream.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": object{
			"resourceVersion": "start", "annotations": object{"k8s.io/initial-events-end": "true"},
		}})
		close(stream.done)
		stopManager(a, syscall.SIGTERM, a.watch("start"))
	})
	t.Run("lease-exempt", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", electionArgs+single, false)
		a.discover(discovery, groupDiscovery, people)
		begin := time.Now()
		a.leaseGet().reject(404)
		create, lease := a.leaseWrite("", "v1", 15, 0, "")
		checkDelay(t, begin, 0, 1300*time.Millisecond)
		create.reply(exchange{status: 201, response: lease})
		list := a.page("")
		checkDelay(t, begin, 750*time.Millisecond, 2300*time.Millisecond)
		// Hold initial sync through the two-second renewal tick. A single
		// token has refilled since LIST, but both GET and PATCH can run.
		a.leaseGet().ok(lease)
		acquired := lease["spec"].(object)["acquireTime"].(string)
		renew, latest := a.leaseWrite("v1", "v2", 15, 0, acquired)
		checkDelay(t, begin, 1750*time.Millisecond, 2750*time.Millisecond)
		renew.ok(latest)
		stopManager(a, syscall.SIGTERM, list)
	})
	t.Run("shared-across-registrations", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", devController+" "+prodController+single+" --api-burst=4", true)
		a.discover(discovery, groupDiscovery, people)
		b := scopedPeople(a, "prod")
		b.discover(discovery, groupDiscovery, prodPeople)
		// Discovery and the two LISTs use the four initial tokens.
		left, right := managerLists(a, b)
		begin := time.Now()
		left.ok(personList("dev", ownerRoot("kai")))
		right.ok(personList("prod", inNamespace("prod", ownerRoot("kai"))))
		want := map[string]bool{people + "/kai": true, prodPeople + "/kai": true}
		for _, delay := range []time.Duration{700 * time.Millisecond, 1700 * time.Millisecond} {
			r := a.receive("GET", "next registration")
			if r.Method != "GET" || !want[r.URL.Path] {
				t.Fatalf("unexpected %s %s", r.Method, r.URL)
			}
			checkDelay(t, begin, delay, 4*time.Second)
			a.checkRequest(r, nil)
			delete(want, r.URL.Path)
			r.reject(404)
		}
		a.finish(false)
	})
	t.Run("burst-refill-shared-across-workers", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "requests", scope+" --workers=4 --api-burst=2"+single, false)
		a.discover(discovery, groupDiscovery, people)
		page := a.expect("GET", people, nil)
		// Refill to exactly two tokens while LIST is held. Keep all four
		// worker GETs in flight so no single worker can take a second key.
		time.Sleep(2100 * time.Millisecond)
		begin := time.Now()
		page.ok(personList("start", ownerRoot("a"), ownerRoot("b"), ownerRoot("c"), ownerRoot("d")))
		want := map[string]bool{people + "/a": true, people + "/b": true, people + "/c": true, people + "/d": true}
		var held []request
		for _, window := range [][2]int{{0, 850}, {0, 850}, {850, 2600}, {1800, 4100}} {
			r := a.receive("GET", "worker")
			if r.Method != "GET" || !want[r.URL.Path] {
				t.Fatalf("unexpected %s %s", r.Method, r.URL)
			}
			checkDelay(t, begin, time.Duration(window[0])*time.Millisecond, time.Duration(window[1])*time.Millisecond)
			a.checkRequest(r, nil)
			delete(want, r.URL.Path)
			held = append(held, r)
		}
		for _, r := range held {
			r.reject(404)
		}
		a.finish(false)
	})
	t.Run("live-get-patch-and-retry", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", devController+single+" --api-burst=3 --retry-base-ms=10", false)
		a.discover(discovery, groupDiscovery, people)
		p := personObject("kai", "1", object{"message": "first"}, nil)
		a.page("").ok(personList("start", p))
		get := a.get("kai")
		begin := time.Now()
		get.ok(p)
		patch := a.patch("kai", "1", object{key: "first"})
		checkDelay(t, begin, 700*time.Millisecond, 3*time.Second)
		patch.reject(409)
		retry := a.get("kai")
		checkDelay(t, begin, 1700*time.Millisecond, 4*time.Second)
		fresh := personObject("kai", "2", object{"message": "second"}, nil)
		retry.ok(fresh)
		next := a.patch("kai", "2", object{key: "second"})
		checkDelay(t, begin, 2700*time.Millisecond, 5*time.Second)
		next.ok(fresh)
		a.finish(false)
	})
	t.Run("cancel-waiting-workers", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, single+" --workers=4")
		a.expect("GET", people, nil).ok(personList("start"))
		stream := a.scopedWatches(map[string]watchScope{"start": {people, false}})["start"]
		for _, name := range []string{"a", "b", "c", "d"} {
			stream.sendEvent("ADDED", ownerRoot(name))
		}
		// Wait for all four callbacks to start, and one to issue a GET.
		// The other three must be cancelable while waiting for capacity.
		held := a.receive("GET", "worker")
		if held.Method != "GET" || !strings.HasPrefix(held.URL.Path, people+"/") {
			t.Fatalf("unexpected %s %s", held.Method, held.URL)
		}
		a.checkRequest(held, nil)
		managerMetrics(t, addr, 1, map[string]controllerSamples{"requests": {ready: 1, active: 4}})
		checkRESTCounts(t, addr, restCounts{{"200", held.Host, "GET"}: 3})
		begin := time.Now()
		stopManager(a, syscall.SIGTERM, stream, held)
		checkDelay(t, begin, 0, 850*time.Millisecond)
	})
	t.Run("deadline-no-phantom-attempt-or-debt", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, single+" --max-attempts=1 --reconcile-timeout-ms=300 --rest-metrics=duration,request-size,response-size")
		list := a.expect("GET", people, nil)
		page := personList("start")
		data, err := json.Marshal(page)
		if err != nil {
			t.Fatal(err)
		}
		begin := time.Now()
		list.ok(page)
		stream := a.scopedWatches(map[string]watchScope{"start": {people, false}})["start"]
		stream.sendEvent("ADDED", ownerRoot("expires"))
		checkRequestMetrics(t, addr, runtimeCounts{failures: 1, timeouts: 1}, 0)
		// A canceled wait has elapsed time but no request, response or
		// status code. The active WATCH counts in the total only.
		restObservations{
			{restLatency, "GET"}:  {0, 700, 245},
			{restSent, "GET"}:     {0, 0},
			{restReceived, "GET"}: {len(groupDiscovery), len(data) + 1},
		}.check(t, addr, list.Host, 3)
		// A leaked reservation would push this next call to the second
		// refill and miss this attempt's fresh 300 ms deadline too.
		time.Sleep(time.Until(begin.Add(1100 * time.Millisecond)))
		stream.sendEvent("ADDED", ownerRoot("next"))
		a.get("next").reject(404)
		checkRequestMetrics(t, addr, runtimeCounts{success: 1, failures: 1, timeouts: 1}, 0)
		stopManager(a, syscall.SIGTERM, stream)
	})
	for mode, args := range map[string]string{
		"client": client, "manager": devController, "requests": scope, "operator": "dev", "rollout": "dev --watch", "assignments": "dev --watch",
	} {
		t.Run(mode+"-upper-bound", func(t *testing.T) {
			t.Parallel()
			a := startRuntime(t, binary, mode, args+maximum, false)
			path := discovery
			if mode == "rollout" {
				path = "/apis/apps/v1"
			}
			if mode == "rollout" || mode == "assignments" {
				stopManager(a, syscall.SIGTERM, a.expect("GET", path, nil))
				return
			}
			if mode == "operator" {
				a.discover(discovery, greetingDiscovery, greetings)
				a.expect("GET", greetings, nil).ok(greetingList("start"))
			} else {
				a.discover(discovery, groupDiscovery, people)
				switch mode {
				case "client":
					a.get("kai").ok(ownerRoot("kai"))
				case "manager":
					a.page("").ok(personList("start"))
				case "requests":
					a.expect("GET", people, nil).ok(personList("start"))
				}
			}
			a.finish(false)
		})
		t.Run(mode+"-orphan-burst", func(t *testing.T) {
			startRuntime(t, binary, mode, args+" --api-burst=10", false).finish(true)
		})
	}
	for name, flags := range map[string]string{
		"zero": "--api-qps=0", "negative": "--api-qps=-1", "plus": "--api-qps=+1", "empty": "--api-qps=", "fraction": "--api-qps=1.5",
		"too-large": "--api-qps=100001", "overflow": "--api-qps=18446744073709551616", "duplicate": "--api-qps=1 --api-qps=1",
		"zero-burst": "--api-qps=1 --api-burst=0", "negative-burst": "--api-burst=-10 --api-qps=10", "plus-burst": "--api-qps=1 --api-burst=+1",
		"empty-burst": "--api-qps=1 --api-burst=", "fraction-burst": "--api-qps=1 --api-burst=2.0", "too-large-burst": "--api-qps=1 --api-burst=100001",
		"duplicate-burst": "--api-qps=1 --api-burst=2 --api-burst=3",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", devController+" --watch "+flags, false).finish(true)
			startRuntime(t, binary, "client", client+" "+flags, false).finish(true)
		})
	}
}
