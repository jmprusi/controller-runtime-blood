package conformance

import (
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestListRecovery(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope     = personArgs + " --cache"
		paged     = " --list-page-size=1"
		discovery = "/apis/lab.example/v1"
		cursor    = "p+/= &?#"
	)
	page := func(a *reconcileAPI, path, token string) request {
		a.t.Helper()
		query := url.Values{"limit": {"1"}}
		if token != "" {
			query.Set("continue", token)
		}
		if path == people {
			query.Set("labelSelector", label+"=true")
		}
		return a.expect("GET", path, query)
	}
	more := func(list object) object { list["metadata"].(object)["continue"] = cursor; return list }
	start := func(t *testing.T, flags string) *reconcileAPI {
		t.Helper()
		a := startReconcile(t, binary, scope+flags, false)
		a.discover(discovery, groupDiscovery, people)
		return a
	}
	stale := personObject("stale", "1", object{"message": "discard"}, nil)
	fresh := personObject("kai", "2", object{"message": "fresh"}, nil)
	t.Run("default-retry", func(t *testing.T) {
		t.Parallel()
		a := start(t, "")
		first := a.page("")
		begin := time.Now()
		first.reject(429)
		next := a.page("")
		checkDelay(t, begin, 80*time.Millisecond, time.Second)
		begin = time.Now()
		next.reject(503)
		last := a.page("")
		checkDelay(t, begin, 175*time.Millisecond, time.Second)
		last.ok(personList("ok", fresh))
		a.patch("kai", "2", object{key: "fresh"}).ok(fresh)
		a.finish(false)
	})
	t.Run("exhausted", func(t *testing.T) {
		t.Parallel()
		a := start(t, "")
		for range 3 {
			a.page("").reject(429)
		}
		a.failed("429")
	})
	t.Run("first-page-expired", func(t *testing.T) {
		a := start(t, paged)
		page(a, people, "").reject(410)
		a.failed("410")
	})
	t.Run("continuation-retry-and-expiry", func(t *testing.T) {
		t.Parallel()
		a := start(t, paged)
		page(a, people, "").ok(more(personList("old", stale)))
		pending := page(a, people, cursor)
		pending.ResponseWriter.Header().Set("Retry-After", "1")
		begin := time.Now()
		pending.reject(429)
		expired := page(a, people, cursor)
		checkDelay(t, begin, 950*time.Millisecond, 2500*time.Millisecond)
		expired.reject(410)
		page(a, people, "").ok(more(personList("new", fresh)))
		page(a, people, cursor).reject(503)
		page(a, people, cursor).ok(personList("new"))
		a.patch("kai", "2", object{key: "fresh"}).ok(fresh)
		a.finish(false)
	})
	t.Run("snapshot-budget", func(t *testing.T) {
		a := start(t, paged)
		for range 3 {
			page(a, people, "").ok(more(personList("old", stale)))
			page(a, people, cursor).reject(410)
		}
		a.failed("410")
	})
	t.Run("expired-watch-relist", func(t *testing.T) {
		a := start(t, paged+" --watch")
		page(a, people, "").ok(personList("roots"))
		a.watch("roots").reject(410)
		page(a, people, "").ok(more(personList("old", stale)))
		page(a, people, cursor).reject(410)
		page(a, people, "").ok(personList("new", fresh))
		a.patch("kai", "2", object{key: "fresh"}).ok(fresh)
		a.watch("new").reject(403)
		a.failed("403")
	})
	t.Run("static-cache-relist-is-atomic", func(t *testing.T) {
		const value = " --cache-value=dev-sync,v1,ConfigMap,spec.binding.keys,data.value"
		a := startRuntime(t, binary, "manager", devController+sharedFlags+paged+value, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		page(a, people, "").ok(personList("root"))
		page(a, configsPath, "").ok(snapshot("first", dynamicConfig("site", "1", "old")).response)
		streams := a.ownedRequests(map[string]string{people: "root", configsPath: "first"})
		roots, secondary := streams[people], streams[configsPath]
		secondary.sendEvent("ERROR", exchange{}.reject(410).response)
		close(secondary.done)
		page(a, configsPath, "").ok(more(snapshot("partial", dynamicConfig("site", "2", "discard")).response))
		held := page(a, configsPath, cursor)
		// During the relist, readers must see the previous complete snapshot.
		p := indexedPerson("kai", "3", "site")
		roots.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.patch("kai", "3", object{key: "old"}).ok(p)
		held.reject(410)
		page(a, configsPath, "").ok(snapshot("new", dynamicConfig("site", "4", "replacement")).response)
		latest := indexedPerson("kai", "5", "site")
		resumed := dynamicSynced(a, configsPath, "new", latest)
		a.patch("kai", "5", object{key: "replacement"}).ok(latest)
		stopManager(a, syscall.SIGTERM, roots, resumed)
	})
	t.Run("dynamic-snapshot", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", devController+sharedFlags+paged+watchValueFlag, false)
		a.discover(discovery, groupDiscovery, people)
		page(a, people, "").ok(personList("root"))
		r := a.watch("root")
		live := indexedPerson("kai", "1", "site")
		r.sendEvent("ADDED", live)
		a.discover("/api/v1", coreDiscovery, people)
		page(a, configsPath, "").ok(more(snapshot("old", dynamicConfig("site", "2", "discard")).response))
		page(a, configsPath, cursor).reject(410)
		page(a, configsPath, "").ok(more(snapshot("ready").response))
		page(a, configsPath, cursor).ok(snapshot("ready", dynamicConfig("site", "3", "replacement")).response)
		stream := dynamicSynced(a, configsPath, "ready", live)
		a.patch("kai", "1", object{key: "replacement"}).ok(live)
		stopManager(a, syscall.SIGTERM, r, stream)
	})
	t.Run("cancel-retry", func(t *testing.T) {
		t.Parallel()
		a := startRuntime(t, binary, "manager", devController+sharedFlags+paged, false)
		a.discover(discovery, groupDiscovery, people)
		p := page(a, people, "")
		p.ResponseWriter.Header().Set("Retry-After", "30")
		p.reject(503)
		select {
		case r := <-a.requests:
			t.Fatalf("ignored Retry-After: %s", r.URL)
		case <-a.exited:
			t.Fatalf("stopped instead of retrying: %s", a.output)
		case <-time.After(150 * time.Millisecond):
		}
		begin := time.Now()
		stopManager(a, syscall.SIGTERM)
		checkDelay(t, begin, 0, time.Second)
	})
	t.Run("operator", func(t *testing.T) {
		a := startRuntime(t, binary, "operator", "dev --watch"+paged, false)
		a.discover(discovery, greetingDiscovery, greetings)
		a.discover("/api/v1", coreDiscovery, greetings)
		page(a, greetings, "").ok(greetingList("roots"))
		page(a, configsPath, "").ok(snapshot("children").response)
		streams := a.scopedWatches(map[string]watchScope{"roots": {greetings, false}, "children": {configsPath, false}})
		stopManager(a, syscall.SIGTERM, streams["roots"], streams["children"])
	})
	t.Run("rollout", func(t *testing.T) {
		a := startRuntime(t, binary, "rollout", "dev --watch"+paged, false)
		a.discover("/apis/apps/v1", rolloutDiscovery, deploymentPath)
		a.expect("GET", deploymentPath, url.Values{"limit": {"1"}, "labelSelector": {reloadLabel + "=true"}}).reject(403)
		a.failed("403")
	})
	t.Run("requests", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", personVersion+" Person dev --list-page-size=2147483647", false)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, url.Values{"limit": {"2147483647"}}).ok(personList("root", fresh))
		a.get("kai").reject(404)
		a.finish(false)
	})
	for _, v := range []string{"0", "-1", "+1", "1.5", "2147483648", "1 --list-page-size=2"} {
		t.Run("invalid-"+strings.ReplaceAll(v, " ", "-"), func(t *testing.T) { startReconcile(t, binary, personArgs+" --list-page-size="+v, false).finish(true) })
	}
	t.Run("legacy", func(t *testing.T) { startQueue(t, binary, "--list-page-size=5").finish(true) })
}
