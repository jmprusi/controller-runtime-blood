package conformance

import (
	"net/url"
	"syscall"
	"testing"
	"time"
)

func TestRequestListThrough(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope     = personVersion + " Person dev"
		flags     = scope + " --watch"
		same      = " --list-dependency=lab.example/v1,Person"
		list      = " --list-dependency=v1,ConfigMap"
		bypass    = " --bypass-cache=v1,ConfigMap"
		live      = list + bypass
		discovery = "/apis/lab.example/v1"
		ordinary  = "application/json"
		cursor    = "token+/=&"
	)
	start := func(t *testing.T, options string, query url.Values, projection bool) (*reconcileAPI, request) {
		t.Helper()
		a := startRuntime(t, binary, "requests", flags+options, false)
		a.discover(discovery, groupDiscovery, people)
		page := a.expect("GET", people, query)
		media := ordinary
		if projection {
			expectAccept(t, page, acceptPartialList).ok(partialList("roots"))
			media = acceptPartial
		} else {
			page.ok(personList("roots"))
		}
		q := url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {"roots"}}
		if selector := query.Get("labelSelector"); selector != "" {
			q.Set("labelSelector", selector)
		}
		return a, expectAccept(t, a.expect("GET", people, q), media)
	}
	t.Run("static", func(t *testing.T) {
		a, r := start(t, same, nil, false)
		for _, name := range []string{"kai", "other"} {
			p := ownerRoot(name)
			r.sendEvent("ADDED", p)
			a.get(name).ok(p)
		}
		close(r.done)
		s := a.scopedWatches(map[string]watchScope{"1": {people, false}})["1"]
		stopManager(a, syscall.SIGTERM, s)
	})
	t.Run("dynamic-confirmed-empty", func(t *testing.T) {
		a, r := start(t, list+" --list-page-size=4 --selector=team=blue", url.Values{"limit": {"4"}, "labelSelector": {"team=blue"}}, false)
		p := ownerRoot("kai")
		p["metadata"].(object)["labels"].(object)["team"] = "blue"
		r.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.discover("/api/v1", coreDiscovery, people)
		// Collection readiness includes an empty snapshot. No name or label
		// restricts future notifications from this secondary.
		a.expect("GET", configsPath, url.Values{"limit": {"4"}}).ok(snapshot("items").response)
		s := dynamicSynced(a, configsPath, "items", p)
		for i, name := range []string{"red", "blue"} {
			s.sendEvent("ADDED", indexedConfig(name, []string{"2", "3"}[i]))
			a.get("kai").ok(p)
		}
		s.sendEvent("DELETED", indexedConfig("red", "4"))
		a.get("kai").ok(p)
		r.sendEvent("DELETED", indexedPerson("kai", "5", ""))
		a.get("kai").reject(404)
		disconnected(t, s)
		stopManager(a, syscall.SIGTERM, r)
	})
	first := func(a *reconcileAPI) {
		a.t.Helper()
		page := snapshot("items", indexedConfig("first", "1")).response
		page["metadata"].(object)["continue"] = cursor
		expectAccept(a.t, a.expect("GET", configsPath, nil), ordinary).ok(page)
	}
	next := func(a *reconcileAPI) request {
		a.t.Helper()
		return expectAccept(a.t, a.expect("GET", configsPath, url.Values{"continue": {cursor}}), ordinary)
	}
	t.Run("live-each-attempt", func(t *testing.T) {
		a, r := start(t, live+" --metadata-only --list-page-size=3", url.Values{"limit": {"3"}}, true)
		p := partialObject(ownerRoot("kai"))
		r.sendEvent("ADDED", p)
		expectAccept(t, a.get("kai"), acceptPartial).ok(p)
		a.discover("/api/v1", coreDiscovery, people)
		first(a)
		next(a).ok(snapshot("items", indexedConfig("second", "2")).response)
		other := partialObject(ownerRoot("other"))
		r.sendEvent("ADDED", other)
		expectAccept(t, a.get("other"), acceptPartial).ok(other)
		expectAccept(t, a.expect("GET", configsPath, nil), ordinary).ok(snapshot("empty").response)
		stopManager(a, syscall.SIGTERM, r)
	})
	for _, stage := range []string{"expired", "missing", "changed-version", "foreign-namespace", "duplicate"} {
		t.Run("live-retry-"+stage, func(t *testing.T) {
			a, r := start(t, live+" --retry-base-ms=80 --max-attempts=2", nil, false)
			p := ownerRoot("kai")
			r.sendEvent("ADDED", p)
			a.get("kai").ok(p)
			a.discover("/api/v1", coreDiscovery, people)
			first(a)
			page := next(a)
			begin := time.Now()
			switch stage {
			case "expired":
				page.reject(410)
			case "missing":
				page.reject(404)
			case "changed-version":
				page.ok(snapshot("changed").response)
			case "foreign-namespace":
				page.ok(snapshot("items", inNamespace("other", indexedConfig("second", "2"))).response)
			case "duplicate":
				page.ok(snapshot("items", indexedConfig("first", "2")).response)
			}
			read := a.get("kai")
			checkDelay(t, begin, 60*time.Millisecond, 2*time.Second)
			read.ok(p)
			a.expect("GET", configsPath, nil).ok(snapshot("fresh").response)
			stopManager(a, syscall.SIGTERM, r)
		})
	}
	for name, args := range map[string]string{
		"once": scope + list, "cluster": "v1 Namespace - --watch" + list,
		"root": flags + same + " --bypass-cache=lab.example/v1,Person", "mismatch": flags + list + " --bypass-cache=v1,Secret",
		"repeated": flags + list + list, "read": flags + list + " --read-dependency=v1,ConfigMap,site",
		"watch": flags + " --watch-dependency=v1,ConfigMap,site" + list,
		"extra": flags + list + ",name", "missing": flags + " --list-dependency=v1", "invalid": flags + list + "/bad",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "requests", args, false).finish(true) })
	}
}
