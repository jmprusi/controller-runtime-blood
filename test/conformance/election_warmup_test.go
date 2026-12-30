package conformance

import (
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Hold both first requests. Neither source synchronization nor Lease
// acquisition may block the other from starting.
func warmupInitial(a *reconcileAPI, query url.Values) (request, request) {
	a.t.Helper()
	l, page := a.receive("GET", "Lease or LIST"), a.receive("GET", "Lease or LIST")
	if l.URL.Path == a.root {
		l, page = page, l
	}
	if l.Method != "GET" || l.URL.Path != leasePath || page.Method != "GET" || page.URL.Path != a.root {
		a.t.Fatalf("unexpected startup requests %s %s and %s %s", l.Method, l.URL, page.Method, page.URL)
	}
	a.checkRequest(l, nil)
	a.checkRequest(page, query)
	return l, page
}

func TestManagerElectionWarmup(t *testing.T) {
	binary := clientBinary(t)
	const (
		flag      = " --leader-election-warmup"
		enabled   = electionArgs + flag + " --retry-period=1"
		discovery = "/apis/lab.example/v1"
		monitor   = " --monitor-object=check,leader,v1,ConfigMap,dev,required,0"
	)
	selected := url.Values{"labelSelector": {label + "=true"}}
	peer := existingLease("peer", "replica-b", oldTime)
	peer["spec"].(object)["leaseDurationSeconds"] = 15
	claim := func(a *reconcileAPI, l request) (request, object) {
		a.t.Helper()
		l.ok(existingLease("released", "", oldTime))
		return a.leaseWrite("released", "mine", 15, 8, "")
	}
	quiet := func(a *reconcileAPI) {
		a.t.Helper()
		select {
		case r := <-a.requests:
			a.t.Fatalf("unexpected standby request %s %s", r.Method, r.URL)
		case <-a.exited:
			a.t.Fatalf("exited during standby: %s", a.output)
		case <-time.After(80 * time.Millisecond):
		}
	}

	t.Run("coalesce-until-lease-confirmed", func(t *testing.T) {
		t.Parallel()
		a, probe, metrics := observedManager(t, binary, enabled+" --cache", true)
		a.discover(discovery, groupDiscovery, people)
		l, page := warmupInitial(a, selected)
		l.ok(peer)
		page.ok(personList("roots", repairTarget("dev")))
		stream := a.watch("roots")
		// More updates than the input buffer. Confirm that the last
		// bookmark was consumed while a different holder owns the Lease.
		var latest object
		for i := 3; i <= 194; i++ {
			latest = repairTarget("dev")
			latest["metadata"].(object)["resourceVersion"] = fmt.Sprint(i)
			latest["spec"].(object)["message"] = fmt.Sprintf("value-%d", i)
			stream.sendEvent("MODIFIED", latest)
		}
		stream.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"resourceVersion": "seen+/="}})
		close(stream.done)
		resumed := a.watch("seen+/=")
		resumed.ResponseWriter.(http.Flusher).Flush()
		checkProbe(t, probe, "GET", "/healthz", 200)
		checkProbe(t, probe, "GET", "/readyz", 503)
		managerMetrics(t, metrics, 0, map[string]controllerSamples{"dev-sync": {}})
		write, lease := claim(a, a.leaseGet())
		quiet(a)
		checkProbe(t, probe, "GET", "/readyz", 503)
		write.ok(lease)
		a.patch("kai", "194", object{key: "value-194"}).ok(latest)
		managerMetrics(t, metrics, 1, map[string]controllerSamples{"dev-sync": {ready: 1, success: 1, patches: 1}})
		checkProbe(t, probe, "GET", "/readyz", 200)
		// The same stream continues after takeover, with no second LIST.
		later := repairTarget("dev")
		later["metadata"].(object)["resourceVersion"] = "196"
		resumed.sendEvent("MODIFIED", later)
		a.patch("kai", "196", object{key: privateMessage}).ok(later)
		stopManager(a, syscall.SIGTERM, resumed)
	})
	t.Run("one-feed-activates-both-controllers", func(t *testing.T) {
		a, probe, metrics := observedManager(t, binary, enabled+" --cache --share-informers "+ownerController, true)
		for range 2 {
			a.discover(discovery, groupDiscovery, people)
		}
		l, page := warmupInitial(a, selected)
		p := personObject("kai", "1", object{"message": "hi", "owner": "ops"}, nil)
		page.ok(personList("roots", p))
		s := a.watch("roots")
		s.ResponseWriter.(http.Flusher).Flush()
		write, lease := claim(a, l)
		managerMetrics(t, metrics, 0, map[string]controllerSamples{"dev-sync": {}, "owners": {}})
		checkProbe(t, probe, "GET", "/readyz", 503)
		write.ok(lease)
		// Hold both conditional writes to prove both workers were activated.
		// Shutdown before either commits so neither worker can consume a
		// newer version from its peer.
		left, right := a.expect("PATCH", people+"/kai", nil), a.expect("PATCH", people+"/kai", nil)
		expected := map[string]string{key: "hi", ownerKey: "ops"}
		for _, r := range []request{left, right} {
			body := readPatch(t, r.Request)
			for k, v := range expected {
				if reflect.DeepEqual(body, object{"metadata": object{"resourceVersion": "1", "annotations": object{k: v}}}) {
					delete(expected, k)
					break
				}
			}
		}
		if len(expected) != 0 {
			t.Fatalf("missing projected writes %v", expected)
		}
		managerMetrics(t, metrics, 1, map[string]controllerSamples{"dev-sync": {active: 1, ready: 1}, "owners": {active: 1, ready: 1}})
		checkProbe(t, probe, "GET", "/readyz", 200)
		stopManager(a, syscall.SIGTERM, s, left, right)
	})
	t.Run("renew-before-sync", func(t *testing.T) {
		t.Parallel()
		a, probe, metrics := observedManager(t, binary, enabled+" --cache --share-informers"+monitor, true)
		a.discover(discovery, groupDiscovery, people)
		l, page := warmupInitial(a, selected)
		write, lease := claim(a, l)
		quiet(a) // leader-only monitor cannot discover until the write succeeds.
		write.ok(lease)
		a.discover("/api/v1", coreDiscovery, people)
		a.expect("GET", configsPath+"/required", nil).ok(indexedConfig("required", "1"))
		managerMetrics(t, metrics, 1, map[string]controllerSamples{"dev-sync": {}})
		checkProbe(t, probe, "GET", "/readyz", 503)
		a.leaseGet().ok(lease)
		renew, next := a.leaseWrite("mine", "renewed", 15, 8, lease["spec"].(object)["acquireTime"].(string))
		renew.ok(next)
		page.ok(personList("roots"))
		stream := a.watch("roots")
		stream.ResponseWriter.(http.Flusher).Flush()
		managerMetrics(t, metrics, 1, map[string]controllerSamples{"dev-sync": {ready: 1}})
		checkProbe(t, probe, "GET", "/readyz", 200)
		stream.sendEvent("ADDED", repairTarget("dev"))
		a.patch("kai", "2", object{key: privateMessage}).ok(repairTarget("dev"))
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("owned-change-while-waiting", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", enabled+" --cache --share-informers --owns=dev-sync,apps/v1,Deployment", true)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		l, page := warmupInitial(a, selected)
		p := ownerRoot("kai")
		page.ok(personList("roots", p))
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "children"))
		s := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "children"})
		child := s[deploymentPath]
		child.sendEvent("ADDED", ownedItem("Deployment", "app", "2", controllerRef(p)))
		child.sendEvent("DELETED", ownedItem("Deployment", "app", "3", controllerRef(p)))
		close(child.done)
		after := a.ownedRequests(map[string]string{deploymentPath: "3"})[deploymentPath]
		write, lease := claim(a, l)
		write.ok(lease)
		fresh := ownerRoot("kai")
		fresh["metadata"].(object)["resourceVersion"] = "fresh"
		fresh["spec"].(object)["message"] = "repair"
		a.get("kai").ok(fresh)
		a.patch("kai", "fresh", object{key: "repair"}).ok(fresh)
		quiet(a)
		stopManager(a, syscall.SIGTERM, s[people], after)
	})
	t.Run("keyed-delete-and-expiry", func(t *testing.T) {
		args := strings.Replace(enabled, ",message", ",requests", 1) + " --cache --share-informers"
		a := startRuntime(t, binary, "manager", args, false)
		a.discover(discovery, groupDiscovery, people)
		l, page := warmupInitial(a, nil)
		page.ok(personList("roots", ownerRoot("removed"), ownerRoot("gone")))
		watch := func(rv string) request { return a.scopedWatches(map[string]watchScope{rv: {people, false}})[rv] }
		stream := watch("roots")
		stream.sendEvent("DELETED", indexedPerson("gone", "2", ""))
		stream.sendEvent("ERROR", exchange{}.reject(410).response)
		close(stream.done)
		a.expect("GET", people, nil).ok(personList("fresh", ownerRoot("added")))
		fresh := watch("fresh")
		write, lease := claim(a, l)
		write.ok(lease)
		pending := map[string]bool{"gone": true, "removed": true, "added": true}
		for len(pending) > 0 {
			r := a.receive("GET", "pending key")
			name := strings.TrimPrefix(r.URL.Path, people+"/")
			if r.Method != "GET" || r.URL.Path != people+"/"+name || !pending[name] {
				t.Fatalf("unexpected %s %s while waiting for %v", r.Method, r.URL, pending)
			}
			a.checkRequest(r, nil)
			delete(pending, name)
			r.reject(404)
		}
		fresh.sendEvent("ADDED", ownerRoot("marker"))
		a.get("marker").reject(404)
		stopManager(a, syscall.SIGTERM, fresh)
	})
	sampleFlags := strings.Replace(enabled, devController, "dev", 1)
	t.Run("operator-finalizer", func(t *testing.T) {
		a := startRuntime(t, binary, "operator", sampleFlags, false)
		a.discover(discovery, greetingDiscovery, greetings)
		a.discover("/api/v1", coreDiscovery, greetings)
		l, page := warmupInitial(a, nil)
		page.ok(greetingList("roots", greeting("kai", "1", "hello")))
		a.expect("GET", configsPath, nil).ok(snapshot("items").response)
		s := a.ownedRequests(map[string]string{greetings: "roots", configsPath: "items"})
		quiet(a)
		write, lease := claim(a, l)
		write.ok(lease)
		patch := operatorMutation(a, "PATCH", greetings+"/kai", object{"metadata": object{"resourceVersion": "1", "finalizers": []string{greetingFinalizer}}})
		stopManager(a, syscall.SIGTERM, s[greetings], s[configsPath], patch)
	})
	t.Run("rollout-waits-to-read-dependency", func(t *testing.T) {
		a := startRuntime(t, binary, "rollout", sampleFlags, false)
		a.discover("/apis/apps/v1", rolloutDiscovery, deploymentPath)
		l, page := warmupInitial(a, url.Values{"labelSelector": {reloadLabel + "=true"}})
		p := rolloutRoot("Deployment", "1", object{"volumes": []object{{"configMap": object{"name": "site"}}}}, "")
		page.ok(ownedList("Deployment", "roots", p))
		root := a.expect("GET", deploymentPath, url.Values{
			"labelSelector": {reloadLabel + "=true"}, "watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {"roots"},
		})
		root.ResponseWriter.(http.Flusher).Flush()
		quiet(a)
		write, lease := claim(a, l)
		write.ok(lease)
		a.discover("/api/v1", coreDiscovery, deploymentPath)
		a.expect("GET", configsPath, nil).ok(snapshot("items").response)
		child := dynamicSyncedAt(a, deploymentPath+"/app", configsPath, "items", p)
		rolloutPatch(a, deploymentPath, "1", `{"site":null}`).ok(p)
		stopManager(a, syscall.SIGTERM, root, child)
	})
	t.Run("standby-cancel-no-release", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", enabled+monitor+" --leader-election-release-on-cancel", false)
		a.discover(discovery, groupDiscovery, people)
		l, page := warmupInitial(a, selected)
		l.ok(peer)
		page.ok(personList("roots", ownerRoot("kai")))
		stream := a.watch("roots")
		stream.sendEvent("ADDED", ownerRoot("queued"))
		quiet(a)
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("watch-error-aborts-election", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", enabled+" --cache", false)
		a.discover(discovery, groupDiscovery, people)
		l, page := warmupInitial(a, selected)
		page.ok(personList("roots", repairTarget("dev")))
		a.watch("roots").reject(403)
		a.failed("403")
		disconnected(t, l)
	})
	for mode, flags := range map[string]string{
		"no-leader": devController + " --watch" + flag, "no-watch": strings.Replace(enabled, " --watch", "", 1),
		"assigned": enabled + "=true", "duplicate": enabled + flag,
	} {
		t.Run("invalid-"+mode, func(t *testing.T) { startRuntime(t, binary, "manager", flags, false).finish(true) })
	}
}
