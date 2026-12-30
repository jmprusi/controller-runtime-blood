package conformance

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"syscall"
	"testing"
	"time"
)

// The manager's own timer must stop the controller and tasks and close
// listeners even when there is no external shutdown signal.
func TestManagerStop(t *testing.T) {
	binary := clientBinary(t)
	const (
		flag      = " --stop-after-ms="
		manager   = devController + " --watch"
		discovery = "/apis/lab.example/v1"
		release   = " --leader-election-release-on-cancel"
	)
	finish := func(a *reconcileAPI, begin time.Time, budget time.Duration, held ...request) {
		a.t.Helper()
		a.finish(false)
		checkDelay(a.t, begin, budget-35*time.Millisecond, budget+1800*time.Millisecond)
		for _, r := range held {
			disconnected(a.t, r)
		}
	}
	start := func(t *testing.T, flags string, ms int) (*reconcileAPI, time.Time) {
		t.Helper()
		begin := time.Now()
		a := startRuntime(t, binary, "manager", flags+fmt.Sprintf("%s%d", flag, ms), true)
		a.discover(discovery, groupDiscovery, people)
		return a, begin
	}
	t.Run("discovery", func(t *testing.T) {
		t.Parallel()
		begin := time.Now()
		a := startRuntime(t, binary, "manager", manager+flag+"450", false)
		held := a.expect("GET", discovery, nil)
		finish(a, begin, 450*time.Millisecond, held)
	})
	for mode, flags := range map[string]string{"independent": manager, "shared": devController + sharedFlags} {
		t.Run(mode+"-initial-sync", func(t *testing.T) {
			t.Parallel()
			a, begin := start(t, flags, 550)
			held := a.page("")
			finish(a, begin, 550*time.Millisecond, held)
		})
	}
	t.Run("lease-acquisition", func(t *testing.T) {
		t.Parallel()
		a, begin := start(t, electionArgs+release, 600)
		finish(a, begin, 600*time.Millisecond, a.leaseGet())
	})
	t.Run("queued-retry-and-active-worker", func(t *testing.T) {
		t.Parallel()
		a, begin := start(t, manager+" --workers=1", 700)
		stream := a.leaderWatch()
		stream.sendEvent("ADDED", ownerRoot("retry"))
		first := a.get("retry")
		first.ResponseWriter.Header().Set("Retry-After", "30")
		first.reject(429)
		stream.sendEvent("ADDED", ownerRoot("active"))
		worker := a.get("active")
		stream.sendEvent("ADDED", ownerRoot("waiting"))
		finish(a, begin, 700*time.Millisecond, stream, worker)
	})
	t.Run("warm-standby", func(t *testing.T) {
		t.Parallel()
		a, begin := start(t, electionArgs+release+" --cache --share-informers --leader-election-warmup", 700)
		lease, page := warmupInitial(a, url.Values{"labelSelector": {label + "=true"}})
		lease.ok(existingLease("peer", "replica-b", futureTime))
		page.ok(personList("start", repairTarget("dev")))
		w := a.watch("start")
		w.sendEvent("ADDED", ownerRoot("next"))
		finish(a, begin, 700*time.Millisecond, w)
	})
	t.Run("release-after-leader-work", func(t *testing.T) {
		t.Parallel()
		a, begin := start(t, electionArgs+release, 850)
		a.leaseGet().reject(404)
		create, lease := a.leaseWrite("", "acquired", 15, 0, "")
		create.reply(exchange{status: 201, response: lease})
		stream := a.leaderWatch()
		stream.sendEvent("ADDED", ownerRoot("kai"))
		worker := a.get("kai")
		// The authenticated release reads the current revision after
		// canceling protected work.
		read := a.leaseGet()
		checkDelay(t, begin, 815*time.Millisecond, 2600*time.Millisecond)
		disconnected(t, worker)
		disconnected(t, stream)
		read.ok(existingLease("fresh", "replica-a", oldTime))
		r := a.expect("PATCH", leasePath, nil)
		body := readPatch(t, r.Request)
		spec, _ := body["spec"].(object)
		meta, _ := body["metadata"].(object)
		if len(body) != 2 || len(meta) != 1 || meta["resourceVersion"] != "fresh" || spec["holderIdentity"] != "" || spec["leaseDurationSeconds"] != float64(1) || spec["leaseTransitions"] != float64(7) {
			t.Fatalf("invalid release: %v", body)
		}
		r.ok(leaseObject("released", spec))
		a.finish(false)
	})
	t.Run("worker-monitor-and-webhook", func(t *testing.T) {
		t.Parallel()
		config, cert, key := webhookCert(t)
		slot := loopback(t)
		hook := webhook{slot.Addr().String(), config, &http.Client{Transport: &http.Transport{TLSClientConfig: config, DisableKeepAlives: true}, Timeout: 3 * time.Second}}
		slot.Close()
		flags := manager + " --webhook-bind-address=" + hook.address + " " + cert + " " + key +
			" --monitor-object=setup,all,v1,ConfigMap,dev,required,0" +
			" --monitor-after=setup,child,elected,apps/v1,Deployment,dev,app,0"
		a, begin := start(t, flags, 1100)
		first, second := a.receive("GET", "discovery or list"), a.receive("GET", "discovery or list")
		if first.URL.Path == people {
			first, second = second, first
		}
		if first.Method != "GET" || first.URL.Path != "/api/v1" || second.Method != "GET" || second.URL.Path != people {
			t.Fatalf("unexpected requests %s and %s", first.URL, second.URL)
		}
		a.checkRequest(first, nil)
		a.checkRequest(second, url.Values{"labelSelector": {label + "=true"}})
		second.ok(personList("start"))
		stream := a.watch("start")
		stream.sendEvent("ADDED", ownerRoot("kai"))
		worker := a.get("kai")
		io.WriteString(first.ResponseWriter, coreDiscovery)
		close(first.done)
		a.expect("GET", configsPath+"/required", nil).ok(indexedConfig("required", "current"))
		a.discover("/apis/apps/v1", appsDiscovery, people)
		child := a.expect("GET", deploymentPath+"/app", nil)
		slow := hook.partial(t)
		defer slow.Close()
		hook.checkReviews(t)
		finish(a, begin, 1100*time.Millisecond, stream, worker, child)
		hook.checkClosed(t, slow)
	})
	t.Run("all-runnable-slots-remain-available", func(t *testing.T) {
		t.Parallel()
		flags := electionArgs + release
		for i := range 32 {
			flags += fmt.Sprintf(" --monitor-object=job-%d,leader,v1,ConfigMap,dev,required,0", i)
		}
		a, begin := start(t, flags, 550)
		a.leaseGet().ok(existingLease("not-acquired", "replica-b", futureTime))
		finish(a, begin, 550*time.Millisecond)
	})
	t.Run("failure-wins", func(t *testing.T) {
		a, _ := start(t, fastElection+release, 86400000)
		a.createLease()
		a.page("").reject(403)
		a.failed("403")
	})
	t.Run("signal-preempts-timer", func(t *testing.T) {
		a, _ := start(t, manager, 86400000)
		w := a.leaderWatch()
		stopManager(a, syscall.SIGTERM, w)
	})
	for mode, v := range map[string]string{"empty": "", "zero": "0", "negative": "-1", "signed": "+1", "fraction": "0.5", "overflow": "86400001", "duplicate": "500" + flag + "600"} {
		t.Run("invalid-"+mode, func(t *testing.T) { startRuntime(t, binary, "manager", manager+flag+v, false).finish(true) })
	}
	t.Run("requires-watch", func(t *testing.T) { startRuntime(t, binary, "manager", devController+flag+"100", false).finish(true) })
	t.Run("manager-only", func(t *testing.T) { startRuntime(t, binary, "operator", "dev --watch"+flag+"100", false).finish(true) })
}
