package conformance

import (
	"net/http"
	"net/url"
	"syscall"
	"testing"
	"time"
)

func TestControllerElection(t *testing.T) {
	binary := clientBinary(t)
	const (
		flag      = " --controller-election="
		discovery = "/apis/lab.example/v1"
		all       = flag + "dev-sync,all"
		cold      = flag + "prod-sync,leader"
		warm      = flag + "owners,warm"
		checks    = " --ready-check=every,controller,dev-sync --ready-check=warm,controller,owners --ready-check=cold,controller,prod-sync"
	)
	selected := url.Values{"labelSelector": {label + "=true"}}
	peer := existingLease("occupied", "replica-b", oldTime)
	peer["spec"].(object)["leaseDurationSeconds"] = 15
	quiet := func(a *reconcileAPI, d time.Duration) {
		a.t.Helper()
		select {
		case r := <-a.requests:
			a.t.Fatalf("unexpected %s %s before election", r.Method, r.URL)
		case <-a.exited:
			a.t.Fatalf("manager stopped before election: %s", a.output)
		case <-time.After(d):
		}
	}
	claim := func(a *reconcileAPI, read request) {
		a.t.Helper()
		read.ok(existingLease("released", "", oldTime))
		write, owned := a.leaseWrite("released", "mine", 15, 8, "")
		quiet(a, 60*time.Millisecond)
		write.ok(owned)
	}
	t.Run("shared-all-and-warm-before-cold", func(t *testing.T) {
		t.Parallel()
		// The first registration is cold. Its pending LIST must not block
		// the other two subscribers or charge their sync time to its budget.
		flags := prodController + " " + electionArgs + " " + ownerController + " --cache --share-informers --cache-sync-timeout-ms=prod-sync,300" + all + cold + warm + checks
		a, probe := probedManager(t, binary, flags)
		for range 3 {
			a.discover(discovery, groupDiscovery, people)
		}
		l, page := warmupInitial(a, selected)
		page.ok(personList("start"))
		s := a.watch("start")
		p := personObject("kai", "1", object{"message": "first", "owner": "stale"}, nil)
		s.sendEvent("ADDED", p)
		a.patch("kai", "1", object{key: "first"}).ok(p)
		// Rebuild the shared cache while still on standby. The warm worker
		// must see the latest owner, not the one originally enqueued.
		s.sendEvent("ERROR", exchange{}.reject(410).response)
		close(s.done)
		newer := personObject("kai", "2", object{"message": "first", "owner": "latest"}, object{key: "first"})
		a.page("").ok(personList("relist", newer))
		resumed := a.watch("relist")
		resumed.ResponseWriter.(http.Flusher).Flush()
		quiet(a, 430*time.Millisecond)
		for route, code := range map[string]int{"/readyz": 503, "/readyz/every": 200, "/readyz/warm": 503, "/readyz/cold": 503, "/healthz": 200} {
			checkProbe(t, probe, "GET", route, code)
		}
		claim(a, l)
		// Takeover may unblock the warm callback and the separate cold
		// snapshot concurrently. Never require either to wait for the other.
		var prodWatch, warmWrite request
		coldListed := false
		for prodWatch.Request == nil || warmWrite.Request == nil {
			r := a.receive("GET or PATCH", "cold sync or warm reconcile")
			switch {
			case r.Method == "GET" && r.URL.Path == prodPeople && r.URL.Query().Get("watch") == "" && !coldListed:
				coldListed = true
				a.checkRequest(r, selected)
				r.ok(personList("prod"))
			case r.Method == "GET" && r.URL.Path == prodPeople && coldListed && prodWatch.Request == nil:
				a.checkRequest(r, url.Values{"labelSelector": {label + "=true"}, "watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {"prod"}})
				r.ResponseWriter.(http.Flusher).Flush()
				prodWatch = r
			case r.Method == "PATCH" && r.URL.Path == people+"/kai" && warmWrite.Request == nil:
				a.checkRequest(r, nil)
				checkPatch(t, r.Request, object{"metadata": object{"resourceVersion": "2", "annotations": object{ownerKey: "latest"}}})
				warmWrite = r
			default:
				t.Fatalf("unexpected request after takeover: %s %s", r.Method, r.URL)
			}
		}
		checkProbe(t, probe, "GET", "/readyz", 200)
		prodWatch.sendEvent("ADDED", repairTarget("prod"))
		coldWrite := scopedPeople(a, "prod").patch("kai", "2", object{key: privateMessage})
		stopManager(a, syscall.SIGTERM, resumed, prodWatch, warmWrite, coldWrite)
	})
	t.Run("all-only-ready-on-standby", func(t *testing.T) {
		a, probe, metrics := observedManager(t, binary, electionArgs+" --cache --leader-election-release-on-cancel"+all, true)
		a.discover(discovery, groupDiscovery, people)
		l, page := warmupInitial(a, selected)
		l.ok(peer)
		page.ok(personList("root"))
		s := a.watch("root")
		s.sendEvent("ADDED", repairTarget("dev"))
		held := a.patch("kai", "2", object{key: privateMessage})
		managerMetrics(t, metrics, 0, map[string]controllerSamples{"dev-sync": {ready: 1, active: 1}})
		checkProbe(t, probe, "GET", "/readyz", 200)
		stopManager(a, syscall.SIGINT, held, s)
	})
	t.Run("independent-warm-default-cold-override", func(t *testing.T) {
		a, probe := probedManager(t, binary, electionArgs+" "+prodController+" --cache --leader-election-warmup"+cold)
		for range 2 {
			a.discover(discovery, groupDiscovery, people)
		}
		l, page := warmupInitial(a, selected)
		page.ok(personList("warm"))
		s := a.watch("warm")
		s.sendEvent("ADDED", repairTarget("dev"))
		close(s.done)
		resumed := a.watch("2")
		resumed.ResponseWriter.(http.Flusher).Flush()
		checkProbe(t, probe, "GET", "/readyz", 503)
		claim(a, l)
		patch, page := a.receive("PATCH", "dev or prod"), a.receive("GET", "dev or prod")
		if patch.Method == "GET" {
			patch, page = page, patch
		}
		if patch.Method != "PATCH" || patch.URL.Path != people+"/kai" || page.Method != "GET" || page.URL.Path != prodPeople {
			t.Fatalf("unexpected activation %s %s", patch.URL, page.URL)
		}
		a.checkRequest(patch, nil)
		checkPatch(t, patch.Request, object{"metadata": object{"resourceVersion": "2", "annotations": object{key: privateMessage}}})
		a.checkRequest(page, selected)
		checkProbe(t, probe, "GET", "/readyz", 503)
		page.ok(personList("prod"))
		prod := scopedPeople(a, "prod").watch("prod")
		checkProbe(t, probe, "GET", "/readyz", 200)
		stopManager(a, syscall.SIGTERM, resumed, prod, patch)
	})
	for _, mode := range []string{"all", "warm", "leader"} {
		t.Run("without-election-"+mode, func(t *testing.T) {
			a := startRuntime(t, binary, "manager", flag+"dev-sync,"+mode+" "+devController+" --cache", false)
			a.discover(discovery, groupDiscovery, people)
			p := repairTarget("dev")
			a.page("").ok(personList("roots", p))
			a.patch("kai", "2", object{key: privateMessage}).ok(p)
			a.finish(false)
		})
	}
	for name, invalid := range map[string]string{
		"missing-name": flag + ",warm", "unknown": flag + "other,all", "missing-mode": flag + "dev-sync", "empty-mode": flag + "dev-sync,",
		"extra": flag + "dev-sync,all,warm", "bad-mode": flag + "dev-sync,elected", "uppercase": flag + "dev-sync,All", "duplicate": all + all,
		"conflicting": all + flag + "dev-sync,leader", "duplicate-default": flag + "dev-sync,leader" + flag + "dev-sync,leader",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", electionArgs+invalid, false).finish(true) })
	}
}
