package conformance

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// controller-runtime v0.25.3 pkg/metrics/client_go_adapter.go installs only
// RequestResult by default. client-go counts the HTTP result of each attempt
// at response headers, independent of successful decoding and stream length.
type restResult struct{ code, host, method string }
type restCounts map[restResult]float64

func checkRESTCounts(t *testing.T, addr string, want restCounts) {
	t.Helper()
	const family = "rest_client_requests_total"
	deadline := time.Now().Add(time.Second)
	for {
		r := readRuntimeMetrics(addr)
		if r.err != nil {
			t.Fatal(r.err)
		}
		for _, s := range []string{fixtureSecret, privateMessage, "api.example.test", "/secret-prefix/"} {
			if bytes.Contains(r.body, []byte(s)) {
				t.Fatal("leaked credential, payload or endpoint detail in metrics")
			}
		}
		parser := expfmt.NewTextParser(model.LegacyValidation)
		families, err := parser.TextToMetricFamilies(bytes.NewReader(r.body))
		if err != nil {
			t.Fatal(err)
		}
		got := restCounts{}
		for name, f := range families {
			if !strings.HasPrefix(name, "rest_client_") {
				continue
			}
			if name != family || f.GetType().String() != "COUNTER" || f.GetHelp() != "Number of HTTP requests, partitioned by status code, method, and host." {
				t.Fatalf("unexpected default REST metric %s, type %s, help %q", name, f.GetType(), f.GetHelp())
			}
			for _, m := range f.Metric {
				labels := map[string]string{}
				for _, l := range m.Label {
					labels[l.GetName()] = l.GetValue()
				}
				k := restResult{labels["code"], labels["host"], labels["method"]}
				v := m.GetCounter().GetValue()
				if len(m.Label) != 3 || k.code == "" || k.host == "" || k.method == "" || v <= 0 || math.Trunc(v) != v || math.IsInf(v, 0) {
					t.Fatalf("invalid REST sample %v", m)
				}
				if _, dup := got[k]; dup {
					t.Fatalf("duplicate REST sample %v", k)
				}
				got[k] = v
			}
		}
		if reflect.DeepEqual(got, want) {
			return
		}
		// A watch may have just flushed headers while the manager is scraping.
		if time.Now().After(deadline) {
			t.Fatalf("REST samples %v, want %v", got, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRESTClientMetrics(t *testing.T) {
	binary := clientBinary(t)
	const discovery = "/apis/lab.example/v1"
	serve := func(a *reconcileAPI) request {
		a.t.Helper()
		d := a.expect("GET", discovery, nil)
		io.WriteString(d.ResponseWriter, groupDiscovery)
		close(d.done)
		a.root = people
		return d
	}
	t.Run("headers-pagination-watch", func(t *testing.T) {
		t.Parallel()
		a, _, addr := observedManager(t, binary, devController+" --watch", false)
		d := a.expect("GET", discovery, nil)
		host := d.Host
		get := restResult{"200", host, "GET"}
		counts := restCounts{}
		check := func() { t.Helper(); checkRESTCounts(t, addr, counts) }
		check()
		d.ResponseWriter.(http.Flusher).Flush()
		counts[get]++
		check()
		io.WriteString(d.ResponseWriter, groupDiscovery)
		close(d.done)
		a.root = people
		a.page("").reject(429)
		counts[restResult{"429", host, "GET"}]++
		first := personList("10")
		first["metadata"].(object)["continue"] = "opaque+/="
		a.page("").ok(first)
		a.page("opaque+/=").ok(personList("10"))
		counts[get] += 2
		stream := a.watch("10")
		check()
		stream.ResponseWriter.(http.Flusher).Flush()
		counts[get]++
		check()
		// An in-stream ERROR is still one successful HTTP response. A
		// separate failed watch HTTP request has its own status code.
		stream.sendEvent("ERROR", exchange{}.reject(410).response)
		close(stream.done)
		relist := a.page("")
		check()
		relist.ok(personList("12"))
		counts[get]++
		a.watch("12").reject(503)
		counts[restResult{"503", host, "GET"}]++
		resumed := a.watch("12")
		check()
		resumed.ResponseWriter.(http.Flusher).Flush()
		counts[get]++
		check()
		check()
		stopManager(a, syscall.SIGTERM, resumed)
	})
	t.Run("worker-conflict-and-events", func(t *testing.T) {
		t.Parallel()
		a, _, addr := observedManager(t, binary, devController+" --watch --record-events --retry-base-ms=20", true)
		host := serve(a).Host
		w := a.leaderWatch()
		p := repairTarget("dev")
		w.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.patch("kai", "2", object{key: privateMessage}).reject(409)
		retry := a.get("kai")
		get := restResult{"200", host, "GET"}
		counts := restCounts{get: 4, {"409", host, "PATCH"}: 1}
		checkRESTCounts(t, addr, counts)
		retry.ok(p)
		counts[get]++
		a.patch("kai", "2", object{key: privateMessage}).ok(p)
		counts[restResult{"200", host, "PATCH"}]++
		event := a.expectEvent("dev-sync", "dev-sync", p)
		checkRESTCounts(t, addr, counts)
		event.WriteHeader(http.StatusNoContent)
		close(event.done)
		counts[restResult{"204", host, "POST"}]++
		w.sendEvent("ADDED", ownerRoot("gone"))
		a.get("gone").reject(404)
		counts[restResult{"404", host, "GET"}]++
		checkRESTCounts(t, addr, counts)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("embedded-status-and-malformed-body", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, "--max-attempts=3 --retry-base-ms=20")
		page := a.expect("GET", people, nil)
		page.ok(personList("1"))
		w := a.scopedWatches(map[string]watchScope{"1": {people, false}})["1"]
		w.sendEvent("ADDED", ownerRoot("kai"))
		a.get("kai").ok(exchange{}.reject(503).response)
		malformed := a.get("kai")
		io.WriteString(malformed.ResponseWriter, "{")
		close(malformed.done)
		a.get("kai").reject(404)
		checkRESTCounts(t, addr, restCounts{{"200", page.Host, "GET"}: 5, {"404", page.Host, "GET"}: 1})
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("transport-error-before-headers", func(t *testing.T) {
		t.Parallel()
		a, _, addr := observedManager(t, binary, devController+sharedFlags, false)
		host := serve(a).Host
		// Start the watch on a fresh socket to exclude transparent idle
		// connection retries in the underlying HTTP transport.
		page := a.page("")
		page.ResponseWriter.Header().Set("Connection", "close")
		page.ok(personList("10"))
		broken := a.watch("10")
		conn, _, err := broken.ResponseWriter.(http.Hijacker).Hijack()
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
		close(broken.done)
		retry := a.watch("10")
		checkRESTCounts(t, addr, restCounts{{"200", host, "GET"}: 2, {"<error>", host, "GET"}: 1})
		stopManager(a, syscall.SIGTERM, retry)
	})

	t.Run("independent-election-host", func(t *testing.T) {
		const election = "/apis/" + leaseVersion
		l := loopback(t)
		addr := l.Addr().String()
		l.Close()
		a := dedicatedElectionClient(binary, election)(t, electionArgs+" --retry-period=7 "+metricsFlag+addr, "override")
		host := serve(a).Host
		other := a.expect("GET", election, nil)
		if other.Host == host {
			t.Fatal("election and workload API authorities must be distinct")
		}
		other.ok(object{"apiVersion": "v1", "kind": "APIResourceList", "groupVersion": leaseVersion,
			"resources": []object{{"name": "leases", "kind": "Lease", "namespaced": true}}})
		a.leaseGet().reject(404)
		create, owned := a.leaseWrite("", "acquired", 15, 0, "")
		create.reply(exchange{status: 201, response: owned})
		w := a.leaderWatch()
		checkRESTCounts(t, addr, restCounts{
			{"200", host, "GET"}: 3, {"200", other.Host, "GET"}: 1,
			{"404", other.Host, "GET"}: 1, {"201", other.Host, "POST"}: 1,
		})
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("operator-delete", func(t *testing.T) {
		l := loopback(t)
		addr := l.Addr().String()
		l.Close()
		a := startRuntime(t, binary, "operator", "dev "+metricsFlag+addr, false)
		a.discover(discovery, greetingDiscovery, greetings)
		p := greeting("kai", "1", nil, greetingFinalizer)
		p["metadata"].(object)["deletionTimestamp"] = deletingAt
		page := a.expect("GET", greetings, nil)
		page.ok(greetingList("roots", p))
		a.discover("/api/v1", coreDiscovery, greetings)
		a.expect("GET", configsPath+"/kai", nil).ok(greetingConfig(p, "2", "old"))
		del := operatorMutation(a, "DELETE", configsPath+"/kai", object{"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": object{"uid": "child-kai", "resourceVersion": "2"}})
		del.reply(exchange{status: 202, response: object{"apiVersion": "v1", "kind": "Status", "status": "Success"}})
		next := a.get("kai")
		checkRESTCounts(t, addr, restCounts{{"200", page.Host, "GET"}: 4, {"202", page.Host, "DELETE"}: 1})
		next.reject(404)
		a.finish(false)
	})
	t.Run("http2-kubeconfig-prefix", func(t *testing.T) {
		const prefix = "/secret-prefix/tenant"
		const tlsName = "api.example.test"
		cert, ca := clientChain(t, tlsName)
		a := &reconcileAPI{root: prefix + people, token: fixtureSecret + "-metrics"}
		var addr, host string
		a.queueAPI = startScripted(t, binary, func(s *httptest.Server) []string {
			startProtocolServer(t, s, cert, "proxy")
			host = s.Listener.Addr().String()
			l := loopback(t)
			defer l.Close()
			addr = l.Addr().String()
			cfg := object{"apiVersion": "v1", "kind": "Config", "current-context": "dev",
				"contexts": []object{{"name": "dev", "context": object{"cluster": "api", "user": "demo"}}},
				"clusters": []object{{"name": "api", "cluster": object{"server": s.URL + prefix, "tls-server-name": tlsName, "certificate-authority": strings.TrimPrefix(ca, "--ca-file=")}}},
				"users":    []object{{"name": "demo", "user": object{"token": a.token}}}}
			data, err := json.Marshal(cfg)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "kubeconfig")
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			return []string{"manager", "kubeconfig", "--kubeconfig=" + path, "--kubeconfig-server-options", "--http2", metricsFlag + addr, devController, "--watch"}
		})
		a.discover(prefix+discovery, groupDiscovery, a.root)
		a.page("").ok(personList("root"))
		w := a.watch("root")
		w.ResponseWriter.(http.Flusher).Flush()
		checkRESTCounts(t, addr, restCounts{{"200", host, "GET"}: 3})
		p := repairTarget("dev")
		w.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.patch("kai", "2", object{key: privateMessage}).ok(p)
		checkRESTCounts(t, addr, restCounts{{"200", host, "GET"}: 4, {"200", host, "PATCH"}: 1})
		stopManager(a, syscall.SIGTERM, w)
	})
}
