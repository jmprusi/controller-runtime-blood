package conformance

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The REST retry budget belongs to one ordinary GET. It is independent of
// the controller's callback retries and the reflector's watch recovery.
func TestAPIRequestRetries(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope     = personVersion + " Person --namespace=dev"
		named     = scope + " --name=kai"
		get       = "get " + named
		flag      = " --api-max-retries="
		once      = flag + "1"
		metrics   = " --rest-metrics=retries"
		discovery = "/apis/lab.example/v1"
	)
	reject := func(r request, code int, after string) {
		r.ResponseWriter.Header().Set("Retry-After", after)
		r.reject(code)
	}
	size := func(t *testing.T, item object) int {
		t.Helper()
		body, err := json.Marshal(item)
		if err != nil {
			t.Fatal(err)
		}
		return len(body) + 1 // request.ok uses Encoder.Encode
	}
	t.Run("discovery-and-each-page", func(t *testing.T) {
		args := "list " + scope + once + " --all-pages --limit=1 --metadata-only --label-selector=tier=a,b!=c"
		a := startRuntime(t, binary, "client", args, false)
		reject(a.expect("GET", discovery, nil), 429, "0")
		a.discover(discovery, groupDiscovery, people)
		q := url.Values{"limit": {"1"}, "labelSelector": {"tier=a,b!=c"}}
		page := func() request {
			t.Helper()
			return expectAccept(t, a.expect("GET", people, q), acceptPartialList)
		}
		first, second := partialObject(ownerRoot("a")), partialObject(ownerRoot("b"))
		result := partialList("12", first)
		result["metadata"].(object)["continue"] = "opaque+/=&"
		reject(page(), 500, "0")
		page().ok(result)
		q.Set("continue", "opaque+/=&")
		reject(page(), 599, "0")
		page().ok(partialList("12", second))
		a.finish(false)
		want, err := json.Marshal(partialList("12", first, second))
		if err != nil {
			t.Fatal(err)
		}
		checkClientJSON(t, a.output, string(want))
	})
	t.Run("http2-rotate-on-retry", func(t *testing.T) {
		t.Parallel()
		cert, ca := clientChain(t, "127.0.0.1")
		file := filepath.Join(t.TempDir(), "token")
		a := &reconcileAPI{}
		rotate := func(token string) {
			t.Helper()
			a.token = token
			if err := os.WriteFile(file, []byte(token+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
		}
		rotate("first-fixture")
		a.queueAPI = startScripted(t, binary, func(s *httptest.Server) []string {
			startProtocolServer(t, s, cert, "http2")
			args := []string{"client", s.URL, "get", personVersion, "Person", "--namespace=dev", "--name=kai", "--http2", ca, "--token-file=" + file}
			return append(args, strings.TrimSpace(once))
		})
		a.discover(discovery, groupDiscovery, people)
		first := a.get("kai")
		rotate("second-fixture")
		first.ResponseWriter.Header().Set("Content-Type", "text/plain")
		first.ResponseWriter.Header().Set("Retry-After", "1")
		begin := time.Now()
		first.WriteHeader(503)
		io.WriteString(first.ResponseWriter, privateMessage)
		close(first.done)
		retry := a.get("kai")
		checkDelay(t, begin, 930*time.Millisecond, 3*time.Second)
		io.WriteString(retry.ResponseWriter, stored)
		close(retry.done)
		a.finish(false)
		checkClientJSON(t, a.output, stored)
	})
	t.Run("discard-intermediate-body", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "client", get+once, false)
		a.discover(discovery, groupDiscovery, people)
		first := a.get("kai")
		first.ResponseWriter.Header().Set("Retry-After", "0")
		first.ResponseWriter.Header().Set("Content-Length", "100000")
		first.WriteHeader(503)
		io.WriteString(first.ResponseWriter, privateMessage)
		first.ResponseWriter.(http.Flusher).Flush()
		// Never supply the rest of the response body. The retry decision
		// relies only on the failed status and the complete header block.
		retry := a.get("kai")
		disconnected(t, first)
		io.WriteString(retry.ResponseWriter, stored)
		close(retry.done)
		a.finish(false)
		checkClientJSON(t, a.output, stored)
	})
	t.Run("openapi", func(t *testing.T) {
		const schema = `{"openapi":"3.0.0","paths":{},"components":{"schemas":{}}}`
		a := startRuntime(t, binary, "client", "openapi v1"+once, false)
		reject(a.expect("GET", "/openapi/v3/api/v1", nil), 502, "0")
		r := a.expect("GET", "/openapi/v3/api/v1", nil)
		io.WriteString(r.ResponseWriter, schema)
		close(r.done)
		a.finish(false)
		if string(a.output) != schema {
			t.Fatalf("unexpected schema %q", a.output)
		}
	})
	t.Run("ten-extra-attempts", func(t *testing.T) {
		a := startRuntime(t, binary, "client", get+flag+"10", false)
		a.discover(discovery, groupDiscovery, people)
		for range 10 {
			reject(a.get("kai"), 429, "0")
		}
		a.get("kai").ok(ownerRoot("kai"))
		a.finish(false)
	})
	t.Run("final-status-only", func(t *testing.T) {
		a := startRuntime(t, binary, "client", get+flag+"2 --status-json", false)
		a.discover(discovery, groupDiscovery, people)
		reject(a.get("kai"), 503, "0")
		reject(a.get("kai"), 500, "0")
		reject(a.get("kai"), 429, "0")
		a.finish(true)
		checkClientJSON(t, a.output, `{"apiVersion":"v1","kind":"Status","status":"Failure","code":429,"reason":"TooManyRequests"}`)
	})
	for name, tc := range map[string]struct {
		code  int
		after []string
	}{
		"default-off": {429, []string{"0"}}, "absent": {429, nil}, "details-only": {503, nil}, "wrong-http-status": {403, []string{"0"}},
		"embedded-status": {200, []string{"0"}}, "conflict": {409, []string{"0"}}, "expired": {410, []string{"0"}},
		"empty": {429, []string{""}}, "negative": {429, []string{"-1"}}, "signed": {503, []string{"+1"}}, "fraction": {503, []string{"0.1"}},
		"date": {503, []string{"Mon, 02 Jan 2006 15:04:05 GMT"}}, "combined": {503, []string{"0, 0"}},
		"duplicate": {429, []string{"0", "0"}}, "over-limit": {503, []string{"61"}}, "overflow": {503, []string{"18446744073709551616"}},
	} {
		t.Run("no-retry-"+name, func(t *testing.T) {
			args := get + once
			if name == "default-off" {
				args = get
			}
			a := startRuntime(t, binary, "client", args, false)
			a.discover(discovery, groupDiscovery, people)
			r := a.get("kai")
			for _, s := range tc.after {
				r.ResponseWriter.Header().Add("Retry-After", s)
			}
			fail := exchange{}.reject(tc.code)
			if tc.code == 200 || tc.code == 403 {
				fail.response = exchange{}.reject(429).response
			}
			if name == "details-only" {
				fail.response["details"] = object{"retryAfterSeconds": 1}
			}
			r.reply(fail)
			a.finish(true)
		})
	}
	for name, tc := range map[string]clientCase{
		"post":   {args: "create " + scope, method: "POST", target: people, input: person, media: "application/json"},
		"put":    {args: "update " + named, method: "PUT", target: people + "/kai", input: person, media: "application/json"},
		"patch":  {args: "patch " + named, method: "PATCH", target: people + "/kai", input: `{"spec":{"message":"changed"}}`, media: "application/merge-patch+json"},
		"delete": {args: "delete " + named, method: "DELETE", target: people + "/kai"},
		"watch":  {args: "watch " + scope, method: "GET", target: people + "?watch=true"},
	} {
		t.Run("no-replay-"+name, func(t *testing.T) {
			tc.args += once
			tc.status, tc.reason, tc.reply = 503, "ServiceUnavailable", `{"apiVersion":"v1","kind":"Status","status":"Failure","code":503,"reason":"ServiceUnavailable"}`
			// runClientAt also insists on exactly one discovery and one resource request.
			runClientAt(t, binary, tc, func(h http.Handler) clientEndpoint {
				return localClientEndpoint(t)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path != discovery {
						w.Header().Set("Retry-After", "0")
					}
					h.ServeHTTP(w, r)
				}))
			})
		})
	}
	t.Run("no-replay-logs", func(t *testing.T) {
		const pods = `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"pods","kind":"Pod","namespaced":true},{"name":"pods/log","kind":"Pod","namespaced":true,"verbs":["get"]}]}`
		a := startRuntime(t, binary, "client", "logs v1 Pod --namespace=dev --name=kai"+once, false)
		a.discover("/api/v1", pods, "/api/v1/namespaces/dev/pods")
		reject(a.get("kai/log"), 429, "0")
		a.finish(true)
	})
	t.Run("attempt-and-logical-call-metrics", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, flag+"2 --api-qps=1 --api-burst=3 --max-attempts=1"+metrics+",duration,request-size,response-size,rate-limiter")
		page := personList("9")
		list := a.expect("GET", people, nil)
		list.ok(page)
		w := a.scopedWatches(map[string]watchScope{"9": {people, false}})["9"]
		item := ownerRoot("kai")
		w.sendEvent("ADDED", item)
		begin := time.Now()
		reject(a.get("kai"), 429, "0")
		second := a.get("kai")
		checkDelay(t, begin, 700*time.Millisecond, 3*time.Second)
		// The second attempt acquired a token, but has no response headers.
		// Discovery and LIST are still the only completed logical calls.
		want := restObservations{
			{restLatency, "GET"}:  {0, 0},
			{restSent, "GET"}:     {0, 0, 0},
			{restReceived, "GET"}: {len(groupDiscovery), size(t, page)},
			{restLimiter, "GET"}:  {0, 0, 0, 650},
		}
		want.check(t, addr, w.Host, 4)
		reject(second, 503, "1")
		last := a.get("kai")
		checkDelay(t, begin, 1650*time.Millisecond, 4*time.Second)
		retried := restCounts{{"503", w.Host, "GET"}: 1}
		want[restSeries{restSent, "GET"}] = []int{0, 0, 0, 0}
		want[restSeries{restLimiter, "GET"}] = []int{0, 0, 0, 650, 0}
		want.checkWithRetries(t, addr, w.Host, 5, retried)
		last.ok(item)
		checkRequestMetrics(t, addr, runtimeCounts{success: 1}, 0)
		want[restSeries{restSent, "GET"}] = []int{0, 0, 0, 0, 0}
		want[restSeries{restReceived, "GET"}] = []int{len(groupDiscovery), size(t, page), size(t, item)}
		want[restSeries{restLatency, "GET"}] = []int{0, 0, 1650}
		retried[restResult{"200", w.Host, "GET"}] = 1
		want.checkWithRetries(t, addr, w.Host, 6, retried)
		stopManager(a, syscall.SIGTERM, w)
	})
	for _, stage := range []string{"deadline", "shutdown"} {
		t.Run("interrupt-"+stage, func(t *testing.T) {
			t.Parallel()
			args := once + " --max-attempts=1 --api-qps=100000" + metrics + ",duration,request-size,response-size,rate-limiter"
			if stage == "deadline" {
				args += " --reconcile-timeout-ms=400"
			}
			a, addr := observedRequests(t, binary, args)
			page := personList("9")
			list := a.expect("GET", people, nil)
			list.ok(page)
			w := a.scopedWatches(map[string]watchScope{"9": {people, false}})["9"]
			w.sendEvent("ADDED", ownerRoot("kai"))
			reject(a.get("kai"), 429, "60")
			want := restObservations{
				{restLatency, "GET"}:  {0, 0},
				{restSent, "GET"}:     {0, 0, 0},
				{restReceived, "GET"}: {len(groupDiscovery), size(t, page)},
				{restLimiter, "GET"}:  {0, 0, 0},
			}
			if stage == "deadline" {
				checkRequestMetrics(t, addr, runtimeCounts{failures: 1, timeouts: 1}, 0)
				want[restSeries{restLatency, "GET"}] = []int{0, 0, 300}
			} else {
				managerMetrics(t, addr, 1, map[string]controllerSamples{"requests": {ready: 1, active: 1}})
			}
			want.check(t, addr, w.Host, 4)
			begin := time.Now()
			stopManager(a, syscall.SIGTERM, w)
			checkDelay(t, begin, 0, 1500*time.Millisecond)
		})
	}
	t.Run("transport-error-on-retry", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, flag+"2 --max-attempts=1"+metrics)
		a.expect("GET", people, nil).ok(personList("9"))
		w := a.scopedWatches(map[string]watchScope{"9": {people, false}})["9"]
		w.sendEvent("ADDED", ownerRoot("kai"))
		first := a.get("kai")
		first.ResponseWriter.Header().Set("Connection", "close")
		reject(first, 429, "0")
		retry := a.get("kai")
		c, _, err := retry.ResponseWriter.(http.Hijacker).Hijack()
		if err != nil {
			t.Fatal(err)
		}
		c.Close()
		close(retry.done)
		checkRequestMetrics(t, addr, runtimeCounts{failures: 1}, 0)
		restObservations{}.checkWithRetries(t, addr, w.Host, 5, restCounts{{"<error>", w.Host, "GET"}: 1})
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("lease-retry-follows-election-period", func(t *testing.T) {
		t.Parallel()
		a, _, addr := observedManager(t, binary, fastElection+once+metrics, false)
		a.discover(discovery, groupDiscovery, people)
		r := a.leaseGet()
		begin := time.Now()
		reject(r, 503, "0")
		next := a.leaseGet()
		checkDelay(t, begin, 850*time.Millisecond, 3*time.Second)
		next.reject(404)
		create, lease := a.leaseWrite("", "v1", 3, 0, "")
		create.reply(exchange{status: 201, response: lease})
		w := a.leaderWatch()
		restObservations{}.check(t, addr, w.Host, 6)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("watch-reconnect-is-not-rest-retry", func(t *testing.T) {
		t.Parallel()
		a, _, addr := observedManager(t, binary, devController+" --watch"+once+metrics, false)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("9"))
		reject(a.watch("9"), 503, "0")
		w := a.watch("9")
		w.ResponseWriter.(http.Flusher).Flush()
		restObservations{}.check(t, addr, w.Host, 4)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("metric-disabled", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, once)
		a.expect("GET", people, nil).ok(personList("9"))
		w := a.scopedWatches(map[string]watchScope{"9": {people, false}})["9"]
		w.sendEvent("ADDED", ownerRoot("kai"))
		reject(a.get("kai"), 503, "0")
		a.get("kai").reject(404)
		checkRequestMetrics(t, addr, runtimeCounts{success: 1}, 0)
		checkRESTCounts(t, addr, restCounts{{"200", w.Host, "GET"}: 3, {"503", w.Host, "GET"}: 1, {"404", w.Host, "GET"}: 1})
		stopManager(a, syscall.SIGTERM, w)
	})
	for name, value := range map[string]string{
		"empty": "", "zero": "0", "negative": "-1", "signed": "+1", "fraction": "1.0", "above-max": "11", "overflow": "18446744073709551616", "duplicate": "2" + once,
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", devController+" --watch"+flag+value, false).finish(true)
			startRuntime(t, binary, "client", get+flag+value, false).finish(true)
		})
	}
	t.Run("duplicate-metric", func(t *testing.T) {
		a, _, _ := observedManager(t, binary, devController+" --watch"+metrics+",retries", false)
		a.finish(true)
	})
	t.Run("metric-without-listener", func(t *testing.T) {
		startRuntime(t, binary, "manager", devController+" --watch"+metrics, false).finish(true)
	})
}
