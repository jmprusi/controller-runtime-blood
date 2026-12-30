package conformance

import (
	"syscall"
	"testing"
	"time"
)

func TestRequestReadThrough(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope     = personVersion + " Person dev"
		flags     = scope + " --watch"
		same      = " --read-dependency=lab.example/v1,Person,site"
		read      = " --read-dependency=v1,ConfigMap,site"
		bypass    = " --bypass-cache=v1,ConfigMap"
		live      = read + bypass
		endpoint  = configsPath + "/site"
		discovery = "/apis/lab.example/v1"
		ordinary  = "application/json"
	)
	start := func(t *testing.T, options string) (*reconcileAPI, request) {
		t.Helper()
		a := startRuntime(t, binary, "requests", flags+options, false)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("roots"))
		return a, a.scopedWatches(map[string]watchScope{"roots": {people, false}})["roots"]
	}
	t.Run("static-hit-and-miss", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", flags+same+" --metadata-only", false)
		a.discover(discovery, groupDiscovery, people)
		expectAccept(t, a.expect("GET", people, nil), acceptPartialList).ok(partialList("roots"))
		r := expectAccept(t, a.scopedWatches(map[string]watchScope{"roots": {people, false}})["roots"], acceptPartial)
		// Reading another name on the observed GVK must never result in a
		// second API call, including before that name appears in the cache.
		for _, name := range []string{"before", "site", "after"} {
			p := partialObject(ownerRoot(name))
			r.sendEvent("ADDED", p)
			expectAccept(t, a.get(name), acceptPartial).ok(p)
		}
		close(r.done)
		resumed := a.scopedWatches(map[string]watchScope{"1": {people, false}})["1"]
		stopManager(a, syscall.SIGTERM, resumed)
	})
	t.Run("dynamic", func(t *testing.T) {
		a, r := start(t, read)
		p := ownerRoot("kai")
		r.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.discover("/api/v1", coreDiscovery, people)
		a.expect("GET", configsPath, nil).ok(snapshot("items").response)
		s := dynamicSynced(a, configsPath, "items", p)
		s.sendEvent("ADDED", indexedConfig("unrelated", "2"))
		close(s.done)
		s = a.ownedRequests(map[string]string{configsPath: "2"})[configsPath]
		s.sendEvent("ADDED", indexedConfig("site", "3"))
		a.get("kai").ok(p)
		r.sendEvent("DELETED", indexedPerson("kai", "4", ""))
		a.get("kai").reject(404)
		disconnected(t, s)
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("bypass-each-read", func(t *testing.T) {
		a, r := start(t, bypass+read+" --retry-base-ms=60 --max-attempts=2")
		p := ownerRoot("kai")
		r.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.discover("/api/v1", coreDiscovery, people)
		expectAccept(t, a.expect("GET", endpoint, nil), ordinary).ok(indexedConfig("site", "2"))
		next := indexedPerson("kai", "3", "")
		r.sendEvent("MODIFIED", next)
		a.get("kai").ok(next)
		a.expect("GET", endpoint, nil).reject(404)
		// A confirmed absence ends this callback. No watch is registered, and
		// neither a poll nor an error retry should follow.
		select {
		case call := <-a.requests:
			t.Fatalf("unexpected %s %s", call.Method, call.URL)
		case <-a.exited:
			t.Fatalf("unexpected exit %s", a.output)
		case <-time.After(190 * time.Millisecond):
		}
		stopManager(a, syscall.SIGTERM, r)
	})
	for _, stage := range []string{"discovery", "forbidden", "wrong-key"} {
		t.Run("retry-"+stage, func(t *testing.T) {
			a, r := start(t, live+" --retry-base-ms=80 --max-attempts=2")
			p := ownerRoot("kai")
			r.sendEvent("ADDED", p)
			a.get("kai").ok(p)
			var failed request
			if stage == "discovery" {
				failed = a.expect("GET", "/api/v1", nil)
			} else {
				a.discover("/api/v1", coreDiscovery, people)
				failed = a.expect("GET", endpoint, nil)
			}
			begin := time.Now()
			switch stage {
			case "discovery":
				failed.reject(404)
			case "forbidden":
				failed.reject(403)
			default:
				failed.ok(indexedConfig("unrelated", "3"))
			}
			retry := a.get("kai")
			checkDelay(t, begin, 60*time.Millisecond, 2*time.Second)
			retry.ok(p)
			if stage == "discovery" {
				a.discover("/api/v1", coreDiscovery, people)
			}
			a.expect("GET", endpoint, nil).ok(indexedConfig("site", "4"))
			stopManager(a, syscall.SIGTERM, r)
		})
	}
	t.Run("stale-root", func(t *testing.T) {
		a, r := start(t, live)
		r.sendEvent("ADDED", ownerRoot("kai"))
		changed := indexedPerson("kai", "2", "")
		changed["metadata"].(object)["uid"] = "replacement"
		a.get("kai").ok(changed)
		r.sendEvent("ADDED", ownerRoot("missing"))
		a.get("missing").reject(404)
		r.sendEvent("MODIFIED", changed)
		a.get("kai").ok(changed)
		a.discover("/api/v1", coreDiscovery, people)
		a.expect("GET", endpoint, nil).ok(indexedConfig("site", "3"))
		stopManager(a, syscall.SIGTERM, r)
	})
	for name, args := range map[string]string{
		"once": scope + read, "cluster": "v1 Namespace - --watch" + read,
		"unpaired": flags + bypass, "mismatch": flags + read + " --bypass-cache=v1,Secret",
		"root":           flags + same + " --bypass-cache=lab.example/v1,Person",
		"duplicate-read": flags + read + read, "duplicate-bypass": flags + live + bypass,
		"double-mode":  flags + read + " --watch-dependency=v1,ConfigMap,site",
		"missing-name": flags + " --read-dependency=v1,ConfigMap",
		"unsafe":       flags + read + "/other", "extra": flags + live + ",extra",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "requests", args, false).finish(true) })
	}
}
