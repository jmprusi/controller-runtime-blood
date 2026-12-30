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

// A cold subscriber joining an already-running informer should consume its
// latest snapshot and continue on the same watch. All assertions use the
// actual API traffic; a second LIST or WATCH would be an unexpected call.
func TestControllerElectionShared(t *testing.T) {
	binary := clientBinary(t)
	const (
		discovery = "/apis/lab.example/v1"
		flags     = " --cache --share-informers --controller-election=dev-sync,warm --controller-election=owners,leader"
	)
	selected := url.Values{"labelSelector": {label + "=true"}}
	start := func(t *testing.T, args string, child bool) (*reconcileAPI, string, request, request) {
		t.Helper()
		a, probe := probedManager(t, binary, args)
		for range 2 {
			a.discover(discovery, groupDiscovery, people)
		}
		if child {
			a.discover("/apis/apps/v1", appsDiscovery, people)
		}
		query := selected
		if strings.Contains(args, " --watch-list") {
			query = url.Values{"labelSelector": {label + "=true"}, "watch": {"true"}, "allowWatchBookmarks": {"true"}, "sendInitialEvents": {"true"}, "resourceVersionMatch": {"NotOlderThan"}}
		}
		read, page := warmupInitial(a, query)
		return a, probe, read, page
	}
	acquire := func(a *reconcileAPI, read request) {
		a.t.Helper()
		read.ok(existingLease("released", "", oldTime))
		write, owned := a.leaseWrite("released", "mine", 15, 8, "")
		write.ok(owned)
	}
	row := func(rv string) object {
		p := personObject("kai", rv, object{"message": "m" + rv, "owner": "owner" + rv}, nil)
		p["metadata"].(object)["uid"] = "kai-uid"
		return p
	}
	both := func(a *reconcileAPI, rv string) []request {
		a.t.Helper()
		want := map[string]string{key: "m" + rv, ownerKey: "owner" + rv}
		writes := []request{a.expect("PATCH", people+"/kai", nil), a.expect("PATCH", people+"/kai", nil)}
		for _, w := range writes {
			body := readPatch(a.t, w.Request)
			for k, v := range want {
				if reflect.DeepEqual(body, object{"metadata": object{"resourceVersion": rv, "annotations": object{k: v}}}) {
					delete(want, k)
					break
				}
			}
		}
		if len(want) != 0 {
			a.t.Fatalf("missing repairs for latest shared row: %v", want)
		}
		return writes
	}
	t.Run("join-existing-snapshot", func(t *testing.T) {
		// Register cold first to guard against a shared feed adopting the
		// startup phase of the first matching subscriber.
		a, probe, read, page := start(t, ownerController+" "+electionArgs+flags, false)
		page.ok(personList("init", row("1")))
		s := a.watch("init")
		for i := 2; i <= 18; i++ {
			s.sendEvent("MODIFIED", row(fmt.Sprint(i)))
		}
		close(s.done)
		resumed := a.watch("18")
		resumed.ResponseWriter.(http.Flusher).Flush()
		checkProbe(t, probe, "GET", "/readyz", 503)
		acquire(a, read)
		writes := both(a, "18")
		checkProbe(t, probe, "GET", "/readyz", 200)
		stopManager(a, syscall.SIGTERM, resumed, writes[0], writes[1])
	})
	t.Run("selected-shard-deleted-before-takeover", func(t *testing.T) {
		args := strings.Replace(electionArgs, ",dev,message", ",dev+prod,message", 1) + " " + ownerController + flags
		a, probe, read, page := start(t, args, false)
		page.ok(personList("dev", row("1")))
		prod := scopedPeople(a, "prod")
		prod.page("").ok(personList("prod", inNamespace("prod", row("2"))))
		streams := a.scopedWatches(map[string]watchScope{"dev": {people, true}, "prod": {prodPeople, true}})
		streams["dev"].sendEvent("DELETED", row("3"))
		close(streams["dev"].done)
		resumed := a.watch("3")
		resumed.ResponseWriter.(http.Flusher).Flush()
		acquire(a, read)
		prod.patch("kai", "2", object{key: "m2"}).ok(inNamespace("prod", row("2")))
		checkProbe(t, probe, "GET", "/readyz", 200)
		resumed.sendEvent("ADDED", row("4"))
		writes := both(a, "4")
		stopManager(a, syscall.SIGTERM, resumed, streams["prod"], writes[0], writes[1])
	})
	t.Run("cold-private-child-with-shared-root", func(t *testing.T) {
		a, probe, read, page := start(t, electionArgs+" "+ownerController+flags+" --owns=owners,apps/v1,Deployment", true)
		p := ownerRoot("kai")
		p["metadata"].(object)["uid"] = "kai-uid"
		p["spec"].(object)["owner"] = "team"
		p["metadata"].(object)["annotations"].(object)[ownerKey] = "team"
		page.ok(personList("dev", p))
		root := a.watch("dev")
		root.ResponseWriter.(http.Flusher).Flush()
		acquire(a, read)
		first := a.expect("GET", deploymentPath, nil)
		checkProbe(t, probe, "GET", "/readyz", 503)
		first.ok(ownedList("Deployment", "children"))
		child := a.ownedRequests(map[string]string{deploymentPath: "children"})[deploymentPath]
		checkProbe(t, probe, "GET", "/readyz", 200)
		child.sendEvent("ADDED", ownedItem("Deployment", "app", "2", controllerRef(p)))
		a.get("kai").ok(p)
		child.sendEvent("ERROR", exchange{}.reject(410).response)
		close(child.done)
		relist := a.expect("GET", deploymentPath, nil)
		checkProbe(t, probe, "GET", "/readyz", 503)
		relist.ok(ownedList("Deployment", "fresh"))
		next := a.ownedRequests(map[string]string{deploymentPath: "fresh"}, p)[deploymentPath]
		checkProbe(t, probe, "GET", "/readyz", 200)
		root.sendEvent("MODIFIED", row("9"))
		writes := both(a, "9")
		stopManager(a, syscall.SIGTERM, root, next, writes[0], writes[1])
	})

	const monitor = " --monitor-object=check,leader,v1,ConfigMap,dev,required,0"
	blockedAfterElection := func(a *reconcileAPI, probe string, read request) {
		a.t.Helper()
		acquire(a, read)
		// The leader-only monitor proves the Lease result was processed,
		// even while a subscriber is waiting for its initial snapshot.
		a.discover("/api/v1", coreDiscovery, people)
		a.expect("GET", configsPath+"/required", nil).ok(indexedConfig("required", "1"))
		checkProbe(a.t, probe, "GET", "/readyz", 503)
		select {
		case r := <-a.requests:
			a.t.Fatalf("unexpected %s %s while snapshot incomplete", r.Method, r.URL)
		case <-a.exited:
			a.t.Fatalf("lost manager during sync: %s", a.output)
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Run("join-before-initial-bookmark", func(t *testing.T) {
		a, probe, read, stream := start(t, electionArgs+" "+ownerController+flags+monitor+" --watch-list", false)
		stream.sendEvent("ADDED", row("3"))
		blockedAfterElection(a, probe, read)
		stream.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"resourceVersion": "4", "annotations": object{"k8s.io/initial-events-end": "true"}}})
		writes := both(a, "3")
		checkProbe(t, probe, "GET", "/readyz", 200)
		stopManager(a, syscall.SIGTERM, stream, writes[0], writes[1])
	})
	t.Run("join-during-shared-relist", func(t *testing.T) {
		a, probe, read, page := start(t, electionArgs+" "+ownerController+flags+monitor, false)
		// Only the cold policy has drift. It must not be handed row 1
		// while the physical cache is stale.
		before := row("1")
		before["metadata"].(object)["annotations"] = object{key: "m1"}
		page.ok(personList("start", before))
		s := a.watch("start")
		s.sendEvent("ERROR", exchange{}.reject(410).response)
		close(s.done)
		replacement := a.page("")
		blockedAfterElection(a, probe, read)
		after := row("5")
		after["metadata"].(object)["annotations"] = object{key: "m5"}
		replacement.ok(personList("relist", after))
		resumed, write := a.receive("GET", "watch or patch"), a.receive("PATCH", "watch or patch")
		if resumed.Method == "PATCH" {
			resumed, write = write, resumed
		}
		if resumed.Method != "GET" || resumed.URL.Path != people || write.Method != "PATCH" || write.URL.Path != people+"/kai" {
			t.Fatalf("unexpected calls %s %s", resumed.URL, write.URL)
		}
		a.checkRequest(resumed, url.Values{"labelSelector": {label + "=true"}, "watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {"relist"}})
		a.checkRequest(write, nil)
		checkPatch(t, write.Request, object{"metadata": object{"resourceVersion": "5", "annotations": object{ownerKey: "owner5"}}})
		checkProbe(t, probe, "GET", "/readyz", 200)
		stopManager(a, syscall.SIGTERM, resumed, write)
	})
}
