package conformance

import (
	"net/url"
	"syscall"
	"testing"
	"time"
)

// A secondary resync delivers a local update on the current image. All
// requests, including additional lists or watches, go through the script.
func TestWatchSyncPeriod(t *testing.T) {
	binary := clientBinary(t)
	const (
		discovery    = "/apis/lab.example/v1"
		scope        = personVersion + " Person dev"
		cli          = scope + " --watch --selector=" + label + "=true"
		option       = " --watch-sync-period-ms="
		period       = option + "requests,v1,ConfigMap,"
		owned        = option + "dev-sync,apps/v1,Deployment,"
		handler      = " --handle-request=v1,ConfigMap,"
		mapped       = " --map-request=v1,ConfigMap,data.value"
		update       = handler + "update-new,data.value"
		filter       = " --watch-filter=requests,v1,ConfigMap,"
		ownerUpdates = " --watch-filter=dev-sync,apps/v1,Deployment,update"
	)
	start := func(t *testing.T, opts string, initial ...object) (*reconcileAPI, request, request, time.Time) {
		t.Helper()
		a := startRuntime(t, binary, "requests", cli+opts, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		a.page("").ok(personList("root"))
		page := a.expect("GET", configsPath, nil)
		sync := time.Now()
		page.ok(snapshot("items", initial...).response)
		s := a.ownedRequests(map[string]string{people: "root", configsPath: "items"})
		return a, s[people], s[configsPath], sync
	}
	// No create handler. A tick must present the current image to both
	// update handlers. A real update must still use the actual previous row.
	t.Run("both-update-handlers", func(t *testing.T) {
		t.Parallel()
		item := func(rv, before, after string) object {
			row := indexedConfig("link", rv)
			row["data"] = object{"before": before, "after": after}
			return row
		}
		opts := period + "360" + handler + "update-old,data.before" + handler + "update-new,data.after" + filter + "update"
		a, r, s, began := start(t, opts, item("11", "alpha", "bravo"))
		a.ownedRequests(nil, ownerRoot("alpha"), ownerRoot("bravo"))
		checkDelay(t, began, 310*time.Millisecond, 2*time.Second)
		s.sendEvent("MODIFIED", item("12", "charlie", "delta"))
		a.ownedRequests(nil, ownerRoot("alpha"), ownerRoot("delta"))
		a.ownedRequests(nil, ownerRoot("charlie"), ownerRoot("delta"))
		s.sendEvent("DELETED", item("13", "charlie", "delta"))
		close(s.done)
		next := a.ownedRequests(map[string]string{configsPath: "13"})[configsPath]
		quietResync(t, a, 450*time.Millisecond)
		stopManager(a, syscall.SIGTERM, r, next)
	})
	for _, predicate := range []string{"resource-version", "labels", "generation", "annotations", "create", "delete"} {
		t.Run("filtered-"+predicate, func(t *testing.T) {
			t.Parallel()
			a, r, s, _ := start(t, update+filter+predicate+period+"60", dynamicConfig("link", "17", "hidden"))
			quietResync(t, a, 210*time.Millisecond)
			// A real update passes the changed-value filters. The watch cursor
			// advances even when a lifecycle filter suppresses that update.
			next := dynamicConfig("link", "18", "seen")
			m := next["metadata"].(object)
			m["generation"], m["labels"], m["annotations"] = 2, object{"team": "new"}, object{"note": "new"}
			s.sendEvent("MODIFIED", next)
			if predicate != "create" && predicate != "delete" {
				a.get("seen").reject(404)
			}
			close(s.done)
			resumed := a.ownedRequests(map[string]string{configsPath: "18"})[configsPath]
			quietResync(t, a, 150*time.Millisecond)
			stopManager(a, syscall.SIGTERM, r, resumed)
		})
	}
	t.Run("relist-publish-before-resync", func(t *testing.T) {
		t.Parallel()
		a, r, s, _ := start(t, period+"180"+update, dynamicConfig("link", "2", "retired"))
		a.get("retired").reject(404)
		s.sendEvent("ERROR", exchange{}.reject(410).response)
		close(s.done)
		page := a.expect("GET", configsPath, nil)
		quietResync(t, a, 400*time.Millisecond)
		// New names: relist admits only creates; the handler sees neither
		// until the first local update following complete publication.
		first := snapshot("fresh", dynamicConfig("a", "4", "current")).response
		first["metadata"].(object)["continue"] = "tail"
		page.ok(first)
		last := a.expect("GET", configsPath, url.Values{"continue": {"tail"}})
		quietResync(t, a, 400*time.Millisecond)
		last.ok(snapshot("fresh", dynamicConfig("b", "5", "peer")).response)
		next := a.ownedRequests(map[string]string{configsPath: "fresh"}, ownerRoot("current"), ownerRoot("peer"))[configsPath]
		stopManager(a, syscall.SIGTERM, r, next)
	})
	t.Run("primary-and-secondary", func(t *testing.T) {
		t.Parallel()
		a, r, s, _ := start(t, update+period+"155 --sync-period-ms=590", dynamicConfig("link", "1", "secondary"))
		r.sendEvent("ADDED", ownerRoot("primary"))
		a.get("primary").reject(404)
		a.get("secondary").reject(404)
		a.get("secondary").reject(404)
		s.sendEvent("DELETED", indexedConfig("link", "2"))
		a.get("primary").reject(404)
		stopManager(a, syscall.SIGTERM, r, s)
	})
	for name, queue := range map[string]string{"dispatcher": "", "fifo": " --concurrent-queue=requests", "priority": " --concurrent-priority-queue=requests"} {
		t.Run("busy-"+name, func(t *testing.T) {
			t.Parallel()
			a, r, s, _ := start(t, mapped+filter+"update"+period+"90 --workers=2"+queue, dynamicConfig("link", "1", "held"))
			held := a.get("held")
			quietResync(t, a, 320*time.Millisecond)
			// Consume the delete and reopen at its cursor before releasing
			// the worker. Any further dispatch must be from an earlier tick.
			s.sendEvent("DELETED", indexedConfig("link", "2"))
			close(s.done)
			resumed := a.ownedRequests(map[string]string{configsPath: "2"})[configsPath]
			held.reject(404)
			if queue != "" {
				a.get("held").reject(404)
			}
			quietResync(t, a, 240*time.Millisecond)
			stopManager(a, syscall.SIGTERM, r, resumed)
		})
	}
	t.Run("preserve-retry", func(t *testing.T) {
		t.Parallel()
		a, r, s, _ := start(t, period+"65"+update+" --retry-base-ms=540", dynamicConfig("link", "1", "retry"))
		failed := a.get("retry")
		began := time.Now()
		failed.reject(503)
		retry := a.get("retry")
		checkDelay(t, began, 500*time.Millisecond, 2*time.Second)
		stopManager(a, syscall.SIGTERM, r, s, retry)
	})
	// Ownership uses projected references, refuses stale UIDs and checks
	// the root again before writing. There is no live child lookup.
	for name, opts := range map[string]string{"private": "", "shared": " --share-informers", "metadata": " --share-informers --metadata-only=dev-sync,apps/v1,Deployment"} {
		t.Run("owned-"+name, func(t *testing.T) {
			t.Parallel()
			a := startRuntime(t, binary, "manager", ownedManager+opts+ownerUpdates+owned+"230", false)
			a.discover(discovery, groupDiscovery, people)
			a.discover("/apis/apps/v1", appsDiscovery, people)
			p := ownerRoot("root")
			a.page("").ok(personList("roots", p, ownerRoot("other")))
			valid := ownedItem("Deployment", "app", "1", controllerRef(p))
			stale := controllerRef(ownerRoot("other"))
			stale["uid"] = "old-uid"
			orphan := ownedItem("Deployment", "orphan", "2", stale)
			page := a.expect("GET", deploymentPath, nil)
			began := time.Now()
			if name == "metadata" {
				expectAccept(t, page, acceptPartialList).ok(partialList("deps", partialObject(valid), partialObject(orphan)))
			} else {
				page.ok(ownedList("Deployment", "deps", valid, orphan))
			}
			streams := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps"})
			if name == "metadata" {
				expectAccept(t, streams[deploymentPath], acceptPartial)
			}
			first := a.get("root")
			checkDelay(t, began, 190*time.Millisecond, 2*time.Second)
			replacement := ownerRoot("root")
			replacement["metadata"].(object)["uid"] = "not-the-owner"
			delete(replacement["metadata"].(object), "annotations")
			first.ok(replacement)
			live := ownerRoot("root")
			delete(live["metadata"].(object), "annotations")
			a.get("root").ok(live)
			write := a.patch("root", "1", object{key: "current"})
			stopManager(a, syscall.SIGTERM, streams[people], streams[deploymentPath], write)
		})
	}
	t.Run("one-feed-two-clocks", func(t *testing.T) {
		t.Parallel()
		const flags = ownedManager + " --share-informers " + ownerController + " --owns=owners,apps/v1,Deployment" + ownerUpdates + " --watch-filter=owners,apps/v1,Deployment,update" + owned + "120" + option + "owners,apps/v1,Deployment,740"
		a := startRuntime(t, binary, "manager", flags, false)
		for range 2 {
			a.discover(discovery, groupDiscovery, people)
			a.discover("/apis/apps/v1", appsDiscovery, people)
		}
		p := ownerRoot("kai")
		p["spec"].(object)["owner"] = "team"
		p["metadata"].(object)["annotations"].(object)[ownerKey] = "team"
		a.page("").ok(personList("roots", p))
		page := a.expect("GET", deploymentPath, nil)
		began := time.Now()
		page.ok(ownedList("Deployment", "deps", ownedItem("Deployment", "app", "2", controllerRef(p))))
		streams := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps"})
		// Holding the fast registration prevents another visit from it.
		// Each distinct annotation identifies the registration on the wire.
		fast := a.get("kai")
		checkDelay(t, began, 95*time.Millisecond, 2*time.Second)
		slow := a.get("kai")
		checkDelay(t, began, 690*time.Millisecond, 3*time.Second)
		live := ownerRoot("kai")
		delete(live["metadata"].(object), "annotations")
		live["spec"].(object)["owner"] = "team"
		fast.ok(live)
		one := a.patch("kai", "1", object{key: "current"})
		slow.ok(live)
		two := a.patch("kai", "1", object{ownerKey: "team"})
		stopManager(a, syscall.SIGTERM, streams[people], streams[deploymentPath], one, two)
	})
	t.Run("reverse-index", func(t *testing.T) {
		t.Parallel()
		const flags = devController + sharedFlags + mapDeployment + ownerUpdates + owned + "200"
		a := startRuntime(t, binary, "manager", flags, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.page("").ok(personList("roots", indexedPerson("match", "1", "blue"), indexedPerson("skip", "1", "red")))
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", indexedDeployment("first", "1", "blue"), indexedDeployment("second", "2", "blue")))
		w := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps"})
		a.get("match").ok(indexedPerson("match", "1", "blue"))
		// Remove both matches before the next tick. Delete notifications
		// are filtered but still evict rows from the index.
		w[deploymentPath].sendEvent("DELETED", indexedDeployment("first", "3", "blue"))
		w[deploymentPath].sendEvent("DELETED", indexedDeployment("second", "4", "blue"))
		quietResync(t, a, 430*time.Millisecond)
		stopManager(a, syscall.SIGTERM, w[people], w[deploymentPath])
	})
	t.Run("two-secondary-kinds", func(t *testing.T) {
		t.Parallel()
		// Configure timers before their watches and in the opposite order.
		// The held fast key must not block or advance the slower kind.
		const flags = cli + " --workers=2" + option + "requests,apps/v1,Deployment,670" + period + "130" + update +
			" --handle-request=apps/v1,Deployment,update-new,metadata.name"
		a := startRuntime(t, binary, "requests", flags, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.page("").ok(personList("root"))
		a.expect("GET", configsPath, nil).ok(snapshot("items", dynamicConfig("link", "1", "fast")).response)
		page := a.expect("GET", deploymentPath, nil)
		quietResync(t, a, 260*time.Millisecond)
		began := time.Now()
		page.ok(ownedList("Deployment", "deps", ownedItem("Deployment", "slow", "3")))
		s := a.ownedRequests(map[string]string{people: "root", configsPath: "items", deploymentPath: "deps"})
		one := a.get("fast")
		checkDelay(t, began, 105*time.Millisecond, 2*time.Second)
		two := a.get("slow")
		checkDelay(t, began, 620*time.Millisecond, 3*time.Second)
		stopManager(a, syscall.SIGTERM, s[people], s[configsPath], s[deploymentPath], one, two)
	})
	t.Run("maximum-cancel", func(t *testing.T) {
		a, r, s, _ := start(t, period+"86400000"+update, dynamicConfig("link", "1", "late"))
		stopManager(a, syscall.SIGTERM, r, s)
	})
	for name, opts := range map[string]string{
		"empty": option, "bare": " --watch-sync-period-ms", "missing-ms": option + "requests,v1,ConfigMap", "zero": period + "0",
		"negative": period + "-1", "plus": period + "+1", "fraction": period + "1.5", "overflow": period + "86400001", "integer-overflow": period + "4294967297", "empty-ms": period, "extra": period + "20,30",
		"unknown-name": option + "unknown,v1,ConfigMap,100", "unknown-kind": option + "requests,v1,Secret,100", "wrong-version": option + "requests,v2,ConfigMap,100",
		"root": option + "requests,lab.example/v1,Person,100", "duplicate": period + "100" + period + "200",
	} {
		t.Run("invalid-requests-"+name, func(t *testing.T) { startRuntime(t, binary, "requests", cli+mapped+opts, false).finish(true) })
	}
	for name, args := range map[string]string{
		"uncached": devController + " --watch " + ownsDeployment + owned + "60",
		"oneshot":  devController + " --cache " + ownsDeployment + owned + "60",
		"dynamic":  devController + sharedFlags + watchValueFlag + option + "dev-sync,v1,ConfigMap,60",
		"root":     ownedManager + option + "dev-sync,lab.example/v1,Person,60",
		"missing":  devController + sharedFlags + owned + "60",
		"other":    ownedManager + option + "owners,apps/v1,Deployment,60",
		"zero":     ownedManager + owned + "0", "duplicate": ownedManager + owned + "10" + owned + "10",
	} {
		t.Run("invalid-manager-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", args, false).finish(true) })
	}
	t.Run("invalid-requests-oneshot", func(t *testing.T) { startRuntime(t, binary, "requests", scope+mapped+period+"80", false).finish(true) })
}
