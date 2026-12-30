package conformance

import (
	"io"
	"net/url"
	"syscall"
	"testing"
	"time"
)

func TestCacheSyncTimeout(t *testing.T) {
	binary := clientBinary(t)
	const (
		flag      = " --cache-sync-timeout-ms="
		discovery = "/apis/lab.example/v1"
		shared    = devController + sharedFlags
		local     = devController + informerFlags
	)
	start := func(t *testing.T, args string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", args, false)
		a.discover(discovery, groupDiscovery, people)
		return a
	}
	timeout := func(a *reconcileAPI, name string, start time.Time, held ...request) {
		a.t.Helper()
		a.failed("controller " + name + ": timed out waiting for cache sync")
		checkDelay(a.t, start, 190*time.Millisecond, 1500*time.Millisecond)
		for _, r := range held {
			disconnected(a.t, r)
		}
	}
	for name, mode := range map[string]string{"unshared": local, "shared": shared} {
		t.Run(name+"-blocked-list", func(t *testing.T) {
			t.Parallel()
			a := start(t, mode+flag+"250")
			page := a.page("")
			timeout(a, "dev-sync", time.Now(), page)
		})
		t.Run(name+"-last-source", func(t *testing.T) {
			t.Parallel()
			a := start(t, mode+mapConfigs+flag+"dev-sync,250")
			a.discover("/api/v1", coreDiscovery, people)
			a.page("").ok(personList("1", repairTarget("dev")))
			last := a.expect("GET", configsPath, nil)
			// A complete root LIST cannot release a controller whose
			// secondary snapshot is still missing.
			timeout(a, "dev-sync", time.Now(), last)
		})
	}
	t.Run("later-page-shares-budget", func(t *testing.T) {
		t.Parallel()
		a := start(t, shared+flag+"650")
		first := a.page("")
		begin := time.Now()
		time.Sleep(380 * time.Millisecond)
		page := personList("1", repairTarget("dev"))
		page["metadata"].(object)["continue"] = "page+/="
		first.ok(page)
		last := a.page("page+/=")
		a.failed("controller dev-sync: timed out waiting for cache sync")
		checkDelay(t, begin, 590*time.Millisecond, 925*time.Millisecond)
		disconnected(t, last)
	})
	t.Run("retry-after-is-cancellable", func(t *testing.T) {
		t.Parallel()
		a := start(t, shared+flag+"250")
		first := a.page("")
		begin := time.Now()
		first.ResponseWriter.Header().Set("Retry-After", "3")
		first.reject(429)
		timeout(a, "dev-sync", begin)
	})
	t.Run("short-sibling-already-synced", func(t *testing.T) {
		t.Parallel()
		// The longer named timeout overrides even a later global setting.
		a, addr := probedManager(t, binary, shared+" "+prodController+flag+"prod-sync,2200"+flag+"250")
		a.discover(discovery, groupDiscovery, people)
		a.discover(discovery, groupDiscovery, people)
		a.page("").ok(personList("dev"))
		prod := scopedPeople(a, "prod")
		slow := prod.page("")
		time.Sleep(420 * time.Millisecond)
		checkProbe(t, addr, "GET", "/readyz", 503)
		slow.ok(personList("prod"))
		streams := a.scopedWatches(map[string]watchScope{"dev": {people, true}, "prod": {prodPeople, true}})
		checkProbe(t, addr, "GET", "/readyz", 200)
		stopManager(a, syscall.SIGTERM, streams["dev"], streams["prod"])
	})
	t.Run("earliest-shared-subscriber", func(t *testing.T) {
		t.Parallel()
		a := start(t, shared+" "+ownerController+flag+"3000"+flag+"owners,250")
		a.discover(discovery, groupDiscovery, people)
		one := a.page("")
		timeout(a, "owners", time.Now(), one)
	})
	// A watch-list is not synchronized until its marked bookmark,
	// regardless of how many initial rows or ordinary bookmarks arrive.
	for _, complete := range []bool{false, true} {
		name := "watch-list-missing-boundary"
		if complete {
			name = "watch-list-remains-live"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a := start(t, shared+" --watch-list"+flag+"250")
			s := a.expect("GET", people, url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "sendInitialEvents": {"true"}, "resourceVersionMatch": {"NotOlderThan"}, "labelSelector": {label + "=true"}})
			begin := time.Now()
			s.sendEvent("ADDED", repairTarget("dev"))
			meta := object{"resourceVersion": "sync"}
			if complete {
				meta["annotations"] = object{"k8s.io/initial-events-end": "true"}
			}
			s.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": meta})
			if !complete {
				timeout(a, "dev-sync", begin, s)
				return
			}
			a.patch("kai", "2", object{key: privateMessage}).ok(repairTarget("dev"))
			time.Sleep(400 * time.Millisecond)
			next := personObject("peer", "3", object{"message": "ready"}, nil)
			s.sendEvent("ADDED", next)
			a.patch("peer", "3", object{key: "ready"}).ok(next)
			stopManager(a, syscall.SIGTERM, s)
		})
	}
	t.Run("later-expiry-not-initial-sync", func(t *testing.T) {
		t.Parallel()
		a := start(t, shared+flag+"250")
		a.page("").ok(personList("before"))
		stream := a.watch("before")
		stream.sendEvent("ERROR", exchange{}.reject(410).response)
		close(stream.done)
		relist := a.page("")
		time.Sleep(420 * time.Millisecond)
		relist.ok(personList("after"))
		stopManager(a, syscall.SIGTERM, a.watch("after"))
	})
	t.Run("cold-after-discovery-and-election", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", electionArgs+" --cache --share-informers"+flag+"250", false)
		discover := a.expect("GET", discovery, nil)
		time.Sleep(380 * time.Millisecond)
		io.WriteString(discover.ResponseWriter, groupDiscovery)
		close(discover.done)
		a.root = people
		lease := a.leaseGet()
		time.Sleep(380 * time.Millisecond)
		lease.reject(404)
		create, mine := a.leaseWrite("", "elected", 15, 0, "")
		create.reply(exchange{status: 201, response: mine})
		a.page("").ok(personList("first"))
		stopManager(a, syscall.SIGTERM, a.watch("first"))
	})
	t.Run("warm-standby", func(t *testing.T) {
		t.Parallel()
		a := start(t, electionArgs+" --cache --share-informers --leader-election-warmup"+flag+"250")
		lease, page := warmupInitial(a, url.Values{"labelSelector": {label + "=true"}})
		begin := time.Now()
		lease.ok(existingLease("peer", "replica-b", oldTime))
		timeout(a, "dev-sync", begin, page)
	})
	t.Run("signal", func(t *testing.T) {
		a := start(t, shared+flag+"86400000")
		stopManager(a, syscall.SIGTERM, a.page(""))
	})
	t.Run("operator", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "operator", "dev --watch"+flag+"greetings,250", false)
		a.discover(discovery, greetingDiscovery, greetings)
		a.discover("/api/v1", coreDiscovery, greetings)
		a.expect("GET", greetings, nil).ok(greetingList("roots"))
		held := a.expect("GET", configsPath, nil)
		timeout(a, "greetings", time.Now(), held)
	})
	t.Run("requests", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "requests", personVersion+" Person dev --watch"+flag+"250", false)
		a.discover(discovery, groupDiscovery, people)
		held := a.expect("GET", people, nil)
		timeout(a, "requests", time.Now(), held)
	})
	for name, flags := range map[string]string{
		"one-shot": devController + " --cache" + flag + "250",
		"uncached": devController + " --watch" + flag + "250",
		"empty":    shared + flag, "missing": shared + " --cache-sync-timeout-ms",
		"signed": shared + flag + "+1", "negative": shared + flag + "-1",
		"zero": shared + flag + "0", "fraction": shared + flag + "0.5",
		"overflow": shared + flag + "86400001", "named-zero": shared + flag + "dev-sync,0",
		"named-overflow": shared + flag + "dev-sync,86400001",
		"unknown":        shared + flag + "missing,250", "no-name": shared + flag + ",250",
		"extra": shared + flag + "dev-sync,250,300", "no-duration": shared + flag + "dev-sync,",
		"duplicate-global": shared + flag + "300" + flag + "400",
		"duplicate-named":  shared + flag + "dev-sync,300" + flag + "dev-sync,400",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", flags, false).finish(true) })
	}
}
