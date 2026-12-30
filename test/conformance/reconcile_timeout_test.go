package conformance

import (
	"io"
	"net/http"
	"net/http/httptest"
	"syscall"
	"testing"
	"time"
)

func TestReconcileTimeout(t *testing.T) {
	binary := clientBinary(t)
	const (
		discovery = "/apis/lab.example/v1"
		flag      = "--reconcile-timeout-ms="
		reader    = "--controller=reader,lab.example/v1,Person,dev,requests"
	)

	t.Run("per-attempt-not-queue-or-watch", func(t *testing.T) {
		t.Parallel()
		a, _, addr := observedManager(t, binary, reader+" "+prodController+sharedFlags+" --reconcile-timeout-ms=400 --retry-base-ms=250 --max-attempts=2", true)
		a.discover(discovery, groupDiscovery, people)
		a.discover(discovery, groupDiscovery, people)
		initial := a.expect("GET", people, nil)
		// The requested deadline governs callbacks only. Neither discovery
		// nor synchronization should inherit it.
		time.Sleep(460 * time.Millisecond)
		initial.ok(personList("dev"))
		prod := scopedPeople(a, "prod")
		prod.page("").ok(personList("prod"))
		streams := a.scopedWatches(map[string]watchScope{"dev": {people, false}, "prod": {prodPeople, true}})
		dev, write := streams["dev"], streams["prod"]
		begin := time.Now()
		dev.sendEvent("ADDED", ownerRoot("slow"))
		held := a.get("slow")
		dev.sendEvent("ADDED", ownerRoot("queued"))
		// A second controller can finish work while the first is blocked.
		p := repairTarget("prod")
		write.sendEvent("ADDED", p)
		prod.patch("kai", "2", object{key: privateMessage}).ok(p)
		managerMetrics(t, addr, 1, map[string]controllerSamples{"reader": {ready: 1, active: 1}, "prod-sync": {ready: 1, success: 1, patches: 1}})
		disconnected(t, held)
		checkDelay(t, begin, 360*time.Millisecond, time.Second)
		queued := a.get("queued")
		// This key has waited in the queue for the first key's entire
		// budget. Its own callback still has a fresh deadline.
		time.Sleep(110 * time.Millisecond)
		queued.reject(404)
		retry := a.get("slow")
		checkDelay(t, begin, 610*time.Millisecond, 1500*time.Millisecond)
		retry.ok(ownerRoot("slow"))
		// Both original watches stay usable beyond the attempt timeout.
		dev.sendEvent("ADDED", ownerRoot("ordinary"))
		a.get("ordinary").reject(504)
		a.get("ordinary").reject(404)
		next := inNamespace("prod", ownerRoot("friend"))
		next["spec"].(object)["message"] = "new"
		write.sendEvent("ADDED", next)
		prod.patch("friend", "1", object{key: "new"}).ok(next)
		managerMetrics(t, addr, 1, map[string]controllerSamples{
			"reader":    {ready: 1, success: 3, errors: 2, retries: 2},
			"prod-sync": {ready: 1, success: 2, patches: 2},
		})
		readRuntimeMetrics(addr).parse(t, map[string]runtimeCounts{
			"reader":    {workers: 1, success: 3, failures: 2, timeouts: 1},
			"prod-sync": {workers: 1, success: 2},
		}, true)
		stopManager(a, syscall.SIGTERM, dev, write)
	})
	t.Run("whole-greeting-callback", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "operator", "dev --reconcile-timeout-ms=650 --retry-base-ms=100 --max-attempts=2", false)
		a.discover(discovery, greetingDiscovery, greetings)
		root := greeting("kai", "1", "desired", greetingFinalizer)
		page := a.expect("GET", greetings, nil)
		begin := time.Now()
		page.ok(greetingList("roots", root))
		a.discover("/api/v1", coreDiscovery, greetings)
		child := a.expect("GET", configsPath+"/kai", nil)
		time.Sleep(380 * time.Millisecond)
		child.ok(greetingConfig(root, "2", "old"))
		held := operatorMutation(a, "PATCH", configsPath+"/kai", object{
			"metadata": object{"resourceVersion": "2"}, "data": object{"message": "desired"},
		})
		// Starting the PATCH must not reset the attempt deadline.
		disconnected(t, held)
		checkDelay(t, begin, 600*time.Millisecond, 900*time.Millisecond)
		retry := a.get("kai")
		checkDelay(t, begin, 710*time.Millisecond, 1500*time.Millisecond)
		replacement := greeting("kai", "3", "replacement", greetingFinalizer)
		replacement["metadata"].(object)["uid"] = "replacement"
		retry.ok(replacement)
		a.finish(false)
	})
	t.Run("http2-partial-body", func(t *testing.T) {
		t.Parallel()
		cert, ca := clientChain(t, "127.0.0.1")
		q := startScripted(t, binary, func(s *httptest.Server) []string {
			startProtocolServer(t, s, cert, "direct")
			return []string{"manager", s.URL, devController, ca, "--http2", "--reconcile-timeout-ms=300", "--max-attempts=2"}
		})
		a := &reconcileAPI{queueAPI: q}
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("root", ownerRoot("kai")))
		r := a.get("kai")
		io.WriteString(r.ResponseWriter, `{"metadata":{"name":"kai",`)
		r.ResponseWriter.(http.Flusher).Flush()
		disconnected(t, r)
		// No final DATA frame arrives. The next attempt must decode only
		// its own response and observe the newer value.
		fresh := personObject("kai", "3", object{"message": "fresh"}, nil)
		a.get("kai").ok(fresh)
		a.patch("kai", "3", object{key: "fresh"}).ok(fresh)
		a.finish(false)
	})
	t.Run("dependency-cancellation-and-retry", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, "--read-dependency=v1,ConfigMap,site --bypass-cache=v1,ConfigMap --reconcile-timeout-ms=250 --retry-base-ms=100 --max-attempts=2")
		a.expect("GET", people, nil).ok(personList("root"))
		w := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
		p := ownerRoot("kai")
		w.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.discover("/api/v1", coreDiscovery, people)
		disconnected(t, a.expect("GET", configsPath+"/site", nil))
		a.get("kai").ok(p)
		a.expect("GET", configsPath+"/site", nil).ok(indexedConfig("site", "2"))
		checkRequestMetrics(t, addr, runtimeCounts{success: 1, failures: 1, timeouts: 1}, 1)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("exhausted-and-terminal", func(t *testing.T) {
		t.Parallel()
		a, addr := observedRequests(t, binary, "--reconcile-timeout-ms=180 --max-attempts=2 --retry-base-ms=100")
		a.expect("GET", people, nil).ok(personList("root"))
		w := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
		w.sendEvent("ADDED", ownerRoot("slow"))
		for range 2 {
			disconnected(t, a.get("slow"))
		}
		w.sendEvent("ADDED", ownerRoot("bad"))
		a.get("bad").reject(400)
		checkRequestMetrics(t, addr, runtimeCounts{failures: 3, timeouts: 2, terminal: 1}, 1)
		stopManager(a, syscall.SIGTERM, w)
	})
	t.Run("shutdown-before-deadline", func(t *testing.T) {
		a, addr := observedRequests(t, binary, "--reconcile-timeout-ms=3600000")
		a.expect("GET", people, nil).ok(personList("root"))
		w := a.scopedWatches(map[string]watchScope{"root": {people, false}})["root"]
		w.sendEvent("ADDED", ownerRoot("slow"))
		held := a.get("slow")
		managerMetrics(t, addr, 1, map[string]controllerSamples{"requests": {ready: 1, active: 1}})
		readRuntimeMetrics(addr).parse(t, map[string]runtimeCounts{"requests": {workers: 1, active: 1}}, true)
		stopManager(a, syscall.SIGTERM, w, held)
	})
	t.Run("standalone-fatal-exhaustion", func(t *testing.T) {
		a := startReconcile(t, binary, personArgs+" --reconcile-timeout-ms=160 --max-attempts=1", false)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("1", ownerRoot("kai")))
		disconnected(t, a.get("kai"))
		a.finish(true)
	})
	t.Run("legacy-retry", func(t *testing.T) {
		q := startQueue(t, binary, "--reconcile-timeout-ms=180", "--retry-base-ms=40", "--max-attempts=2")
		cm := configMap("kai", "1", "hello", nil)
		q.respond(list(cm))
		disconnected(t, q.next(read("kai", cm)))
		q.respond(read("kai", cm).reject(404))
		q.finish(false)
	})
	for mode, value := range map[string]string{
		"empty": "", "signed": "+1", "negative": "-1", "zero": "0", "fraction": "0.5",
		"overflow": "3600001", "duplicate": "1 " + flag + "1",
	} {
		t.Run("invalid-"+mode, func(t *testing.T) {
			startRuntime(t, binary, "manager", devController+" "+flag+value, false).finish(true)
		})
	}
}
