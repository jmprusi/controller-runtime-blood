package conformance

import (
	"fmt"
	"net/url"
	"syscall"
	"testing"
	"time"
)

// Cache defaults control local synthetic updates, independently of LIST
// scope, watch cursors, and the explicit registration-level timers.
func TestCacheSyncPeriod(t *testing.T) {
	binary := clientBinary(t)
	const (
		discovery = "/apis/lab.example/v1"
		option    = " --cache-sync-period-ms="
		kind      = option + personVersion + ",Person,"
		child     = option + "apps/v1,Deployment,"
		minimum   = 950 * time.Millisecond
	)
	// Leave the annotation repair unobserved by the watch. Only a local
	// update on the same cached image can issue the identical PATCH again.
	drift := func(ns, rv string) object {
		p := inNamespace(ns, ownerRoot("kai"))
		p["metadata"].(object)["resourceVersion"] = rv
		p["spec"].(object)["message"] = ns
		return p
	}
	repair := func(a *reconcileAPI, ns, rv string) request {
		a.t.Helper()
		return scopedPeople(a, ns).patch("kai", rv, object{key: ns})
	}
	primary := func(t *testing.T, args, path string) (*reconcileAPI, request, time.Time) {
		t.Helper()
		a := startRuntime(t, binary, "manager", args, false)
		a.discover(discovery, groupDiscovery, path)
		page := a.page("")
		began := time.Now()
		page.ok(personList("start"))
		return a, a.scopedWatches(map[string]watchScope{"start": {path, true}})["start"], began
	}
	// No namespace selectors: both objects must arrive over one global
	// collection. Live events are admitted even when a period is zero.
	for _, tc := range []struct{ name, opts, active string }{
		{"global-with-disabled-exception", option + "5" + option + "dev,0", "prod"},
		{"copied-namespace-beats-kind", option + "dev,5" + kind + "0" + option + "0", "dev"},
		{"kind-namespace-beats-kind", kind + "dev,0" + option + "dev,4" + kind + "5", "prod"},
		{"inherit-prefers-kind", kind + "0" + option + "dev,5" + kind + "dev,inherit" + kind + "*,5", "prod"},
		{"inherit-matching-default", option + "0" + kind + "dev,inherit" + option + "dev,5", "dev"},
		{"inherit-global", option + "5" + kind + "dev,inherit" + kind + "*,0", "dev"},
		{"residual-replaces-default-map", option + "dev,5" + kind + "*,0" + kind + "prod,5", "prod"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a, w, began := primary(t, allController+sharedFlags+tc.opts, allPeople)
			for _, ns := range []string{"dev", "prod"} {
				p := drift(ns, "1")
				w.sendEvent("ADDED", p)
				repair(a, ns, "1").ok(p)
			}
			repeat := repair(a, tc.active, "1")
			checkDelay(t, began, minimum, 2300*time.Millisecond)
			repeat.ok(drift(tc.active, "1"))
			// An accidental second admission at the same floor would now run.
			quietResync(t, a, 250*time.Millisecond)
			stopManager(a, syscall.SIGTERM, w)
		})
	}
	t.Run("private-kind-period", func(t *testing.T) {
		t.Parallel()
		// Above the one-second floor, allow the inherited +/-10% jitter
		// and transport overhead. No registration-level period is supplied.
		a, w, began := primary(t, devController+informerFlags+option+"0"+kind+"1600", people)
		p := drift("dev", "2")
		w.sendEvent("ADDED", p)
		repair(a, "dev", "2").ok(p)
		held := repair(a, "dev", "2")
		checkDelay(t, began, 1410*time.Millisecond, 2500*time.Millisecond)
		stopManager(a, syscall.SIGTERM, w, held)
	})
	t.Run("explicit-root-beats-disabled", func(t *testing.T) {
		t.Parallel()
		a, w, began := primary(t, devController+sharedFlags+" --sync-period-ms=200"+kind+"dev,0", people)
		p := drift("dev", "3")
		w.sendEvent("ADDED", p)
		repair(a, "dev", "3").ok(p)
		repair(a, "dev", "3").ok(p)
		checkDelay(t, began, 170*time.Millisecond, 800*time.Millisecond)
		held := repair(a, "dev", "3")
		checkDelay(t, began, 360*time.Millisecond, 950*time.Millisecond)
		stopManager(a, syscall.SIGTERM, w, held)
	})
	t.Run("disabled-still-watches", func(t *testing.T) {
		t.Parallel()
		a, w, _ := primary(t, devController+sharedFlags+option+"1"+kind+"0"+option+"unused,86400000", people)
		w.sendEvent("ADDED", drift("dev", "1"))
		repair(a, "dev", "1").ok(drift("dev", "1"))
		quietResync(t, a, 1250*time.Millisecond)
		// Changing just the revision must not replay old drift. Check
		// silence separately so a real spec update cannot coalesce it.
		w.sendEvent("MODIFIED", drift("dev", "2"))
		quietResync(t, a, 200*time.Millisecond)
		changed := drift("dev", "3")
		changed["spec"].(object)["message"] = "changed"
		w.sendEvent("MODIFIED", changed)
		held := a.patch("kai", "3", object{key: "changed"})
		stopManager(a, syscall.SIGTERM, w, held)
	})
	t.Run("cluster-ignores-namespace-defaults", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", clusterController+sharedFlags+option+"*,0"+option+"dev,0"+option+"1", false)
		a.discover("/api/v1", coreDiscovery, namespaces)
		page := a.page("")
		began := time.Now()
		page.ok(object{"apiVersion": "v1", "kind": "NamespaceList", "metadata": object{"resourceVersion": "roots"}, "items": []object{}})
		w := a.watch("roots")
		ns := object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": "dev", "resourceVersion": "8", "uid": "ns-dev", "labels": object{label: "true"}}, "spec": object{"owner": "team"}}
		w.sendEvent("ADDED", ns)
		a.patch("dev", "8", object{ownerKey: "team"}).ok(ns)
		held := a.patch("dev", "8", object{ownerKey: "team"})
		checkDelay(t, began, minimum, 2300*time.Millisecond)
		stopManager(a, syscall.SIGTERM, w, held)
	})
	// Both registrations consume the same Deployment informer. One has
	// an explicit short period; the other inherits its namespace period.
	t.Run("shared-secondary-independent-registration", func(t *testing.T) {
		t.Parallel()
		const flags = ownedManager + " --share-informers " + ownerController + " --owns=owners,apps/v1,Deployment" +
			" --watch-filter=dev-sync,apps/v1,Deployment,update --watch-filter=owners,apps/v1,Deployment,update" +
			" --watch-sync-period-ms=dev-sync,apps/v1,Deployment,200" + option + "0" + child + "dev,5"
		a := startRuntime(t, binary, "manager", flags, false)
		for range 2 {
			a.discover(discovery, groupDiscovery, people)
			a.discover("/apis/apps/v1", appsDiscovery, people)
		}
		root := ownerRoot("kai")
		root["spec"].(object)["owner"] = "team"
		root["metadata"].(object)["annotations"].(object)[ownerKey] = "team"
		a.page("").ok(personList("roots", root))
		page := a.expect("GET", deploymentPath, nil)
		began := time.Now()
		page.ok(ownedList("Deployment", "deps", ownedItem("Deployment", "app", "2", controllerRef(root))))
		streams := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps"})
		fast := a.get("kai")
		checkDelay(t, began, 170*time.Millisecond, 850*time.Millisecond)
		// Holding the first request excludes another dispatch of its key.
		slow := a.get("kai")
		checkDelay(t, began, minimum, 2300*time.Millisecond)
		live := ownerRoot("kai")
		live["spec"].(object)["owner"] = "team"
		delete(live["metadata"].(object), "annotations")
		fast.ok(live)
		first := a.patch("kai", "1", object{key: "current"})
		slow.ok(live)
		second := a.patch("kai", "1", object{ownerKey: "team"})
		stopManager(a, syscall.SIGTERM, streams[people], streams[deploymentPath], first, second)
	})
	t.Run("relist-blocks-stale-sweep", func(t *testing.T) {
		t.Parallel()
		a, w, _ := primary(t, devController+sharedFlags+option+"5", people)
		w.sendEvent("ADDED", drift("dev", "1"))
		repair(a, "dev", "1").ok(drift("dev", "1"))
		w.sendEvent("ERROR", exchange{}.reject(410).response)
		close(w.done)
		page := a.page("")
		quietResync(t, a, 1250*time.Millisecond)
		page.ok(personList("fresh"))
		resumed := a.watch("fresh")
		resumed.sendEvent("ADDED", drift("dev", "3"))
		repair(a, "dev", "3").ok(drift("dev", "3"))
		held := repair(a, "dev", "3")
		stopManager(a, syscall.SIGTERM, resumed, held)
	})
	t.Run("warmup-clock-starts-at-acquisition", func(t *testing.T) {
		t.Parallel()
		const args = electionArgs + " --cache --share-informers --leader-election-warmup --retry-period=4" + option + "dev,10"
		a := startRuntime(t, binary, "manager", args, false)
		a.discover(discovery, groupDiscovery, people)
		lease, page := warmupInitial(a, url.Values{"labelSelector": {label + "=true"}})
		page.ok(personList("standby", drift("dev", "1")))
		w := a.watch("standby")
		w.sendEvent("MODIFIED", drift("dev", "2"))
		quietResync(t, a, 1250*time.Millisecond)
		lease.ok(existingLease("released", "", oldTime))
		write, ack := a.leaseWrite("released", "mine", 15, 8, "")
		began := time.Now()
		write.ok(ack)
		repair(a, "dev", "2").ok(drift("dev", "2"))
		held := repair(a, "dev", "2")
		checkDelay(t, began, minimum, 2300*time.Millisecond)
		stopManager(a, syscall.SIGTERM, w, held)
	})
	var many string
	for i := range 33 {
		many += fmt.Sprintf("%sns%d,1", option, i)
	}
	const base = devController + sharedFlags
	for name, args := range map[string]string{
		"empty": base + option, "bare": base + " --cache-sync-period-ms", "negative": base + option + "-1", "plus": base + option + "+1", "fraction": base + option + "1.5",
		"maximum": base + option + "86400001", "integer-overflow": base + kind + "4294967297", "empty-namespace": base + option + ",1", "malformed-namespace": base + kind + "Bad_NS,3",
		"empty-ms": base + kind + "dev,", "extra": base + kind + "dev,1,2", "inherit-global": base + option + "inherit", "inherit-namespace": base + option + "dev,inherit", "inherit-kind": base + kind + "inherit",
		"duplicate-global": base + option + "0" + option + "1", "duplicate-namespace": base + option + "*,1" + option + "*,0", "duplicate-kind": base + kind + "4" + kind + "0",
		"duplicate-row": base + kind + "dev,inherit" + kind + "dev,0", "unknown-kind": base + child + "10", "dynamic-only": base + watchValueFlag + option + "v1,ConfigMap,10",
		"cluster-namespace": clusterController + sharedFlags + option + "v1,Namespace,*,1", "many-namespaces": base + many,
		"no-watch": devController + " --cache" + option + "0", "no-cache": devController + " --watch" + option + "10",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", args, false).finish(true)
		})
	}
	for host, args := range map[string]string{"operator": "dev --watch", "requests": personVersion + " Person dev --watch"} {
		t.Run("invalid-"+host, func(t *testing.T) { startRuntime(t, binary, host, args+option+"10", false).finish(true) })
	}
}
