package conformance

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"syscall"
	"testing"
)

// client-go's tryThrottleWithInfo observes the completed wait before the
// transport runs. A wait can finish without ever issuing a request.
func TestAPIRateMetrics(t *testing.T) {
	binary := clientBinary(t)
	const (
		discovery = "/apis/lab.example/v1"
		flag      = " --rest-metrics=rate-limiter"
		manager   = devController + " --watch"
		fast      = " --api-qps=100000"
	)
	get := restSeries{restLimiter, "GET"}

	t.Run("without-limiter", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, flag)
		list := a.expect("GET", people, nil)
		list.ok(personList("start"))
		w := a.scopedWatches(map[string]watchScope{"start": {people, false}})["start"]
		restObservations{}.check(t, addr, list.Host, 3)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("without-metric", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, fast+" --rest-metrics=duration")
		list := a.expect("GET", people, nil)
		restObservations{{restLatency, "GET"}: {0}}.check(t, addr, list.Host, 1)
		stopManager(a, syscall.SIGTERM, list)
	})
	t.Run("before-headers-and-per-page", func(t *testing.T) {
		t.Parallel()
		a, _, addr := observedManager(t, binary, manager+fast+flag, false)
		d := a.expect("GET", discovery, nil)
		want := restObservations{get: {0}}
		want.check(t, addr, d.Host, 0)
		io.WriteString(d.ResponseWriter, groupDiscovery)
		close(d.done)
		a.root = people
		first := a.page("")
		want[get] = []int{0, 0}
		want.check(t, addr, d.Host, 1)
		page := personList("start")
		page["metadata"].(object)["continue"] = "page+/="
		first.ok(page)
		a.page("page+/=").ok(personList("start"))
		// Both a failed and an open watch count as HTTP attempts but
		// neither enters the rate limiter.
		a.watch("start").reject(503)
		w := a.watch("start")
		w.ResponseWriter.(http.Flusher).Flush()
		want[get] = []int{0, 0, 0}
		want.check(t, addr, d.Host, 5)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("timeout-before-transport", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, " --api-qps=1 --max-attempts=1 --reconcile-timeout-ms=350"+
			" --rest-metrics=duration,request-size,rate-limiter,response-size")
		list := a.expect("GET", people, nil)
		page := personList("start")
		data, err := json.Marshal(page)
		if err != nil {
			t.Fatal(err)
		}
		list.ok(page)
		w := a.scopedWatches(map[string]watchScope{"start": {people, false}})["start"]
		w.sendEvent("ADDED", ownerRoot("expires"))
		checkRequestMetrics(t, addr, runtimeCounts{failures: 1, timeouts: 1}, 0)
		// Only discovery and LIST had request and response bytes. The
		// timed-out worker also contributed a wait and a total duration.
		restObservations{
			get:                   {0, 700, 275},
			{restLatency, "GET"}:  {0, 700, 275},
			{restSent, "GET"}:     {0, 0},
			{restReceived, "GET"}: {len(groupDiscovery), len(data) + 1},
		}.check(t, addr, list.Host, 3)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("pending-and-completed-wait", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, " --api-qps=1"+flag)
		list := a.expect("GET", people, nil)
		list.ok(personList("start"))
		w := a.scopedWatches(map[string]watchScope{"start": {people, false}})["start"]
		w.sendEvent("ADDED", ownerRoot("pending"))
		managerMetrics(t, addr, 1, map[string]controllerSamples{"requests": {ready: 1, active: 1}})
		restObservations{get: {0, 700}}.check(t, addr, list.Host, 3)
		worker := a.get("pending")
		restObservations{get: {0, 700, 700}}.check(t, addr, list.Host, 3)
		stopManager(a, syscall.SIGTERM, w, worker)
	})
	t.Run("conflict-retry-and-events", func(t *testing.T) {
		t.Parallel()
		a, _, addr := observedManager(t, binary, manager+" --record-events --retry-base-ms=20 --api-qps=1 --api-burst=3"+flag, false)
		a.discover(discovery, groupDiscovery, people)
		w := a.leaderWatch()
		p := repairTarget("dev")
		w.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.patch("kai", "2", object{key: privateMessage}).reject(409)
		a.get("kai").ok(p)
		a.patch("kai", "2", object{key: privateMessage}).ok(p)
		event := a.expectEvent("dev-sync", "dev-sync", p)
		want := restObservations{
			get:                    {0, 0, 0, 650},
			{restLimiter, "PATCH"}: {650, 650},
			{restLimiter, "POST"}:  {650},
		}
		want.check(t, addr, w.Host, 7)
		event.WriteHeader(http.StatusNoContent)
		close(event.done)
		want.check(t, addr, w.Host, 8)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("election-exempt", func(t *testing.T) {
		t.Parallel()
		a, _, addr := observedManager(t, binary, electionArgs+fast+flag, false)
		a.discover(discovery, groupDiscovery, people)
		a.leaseGet().reject(404)
		create, lease := a.leaseWrite("", "v1", 15, 0, "")
		create.reply(exchange{status: 201, response: lease})
		w := a.leaderWatch()
		// Discovery and LIST acquire tokens. Lease GET and POST, as
		// well as WATCH, are visible only in rest_client_requests_total.
		restObservations{get: {0, 0}}.check(t, addr, w.Host, 5)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("http2-streaming-list-exempt", func(t *testing.T) {
		f := newRotationCases(t)
		l := loopback(t)
		addr := l.Addr().String()
		l.Close()
		a := f.start(t, "manager "+devController+sharedFlags+" --watch-list --http2 "+metricsFlag+addr+fast+flag, "direct")
		a.discover(discovery, groupDiscovery, people)
		q := url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "sendInitialEvents": {"true"}, "resourceVersionMatch": {"NotOlderThan"}, "labelSelector": {label + "=true"}}
		a.expect("GET", people, q).reject(422)
		w := a.leaderWatch()
		restObservations{get: {0, 0}}.check(t, addr, w.Host, 4)
		stopManager(a.reconcileAPI, syscall.SIGTERM, w)
	})
	for name, flags := range map[string]string{
		"duplicate": flag + ",rate-limiter", "duplicate-flag": flag + " --rest-metrics=duration",
		"case": " --rest-metrics=Rate-Limiter", "trailing-comma": flag + ",",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			a, _, _ := observedManager(t, binary, manager+fast+flags, false)
			a.finish(true)
		})
	}
	t.Run("missing-listener", func(t *testing.T) {
		startRuntime(t, binary, "manager", manager+flag+fast, false).finish(true)
	})
}
