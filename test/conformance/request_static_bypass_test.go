package conformance

import (
	"net/url"
	"syscall"
	"testing"
	"time"
)

func TestRequestStaticBypass(t *testing.T) {
	binary := clientBinary(t)
	const (
		gvk       = personVersion + ",Person"
		scope     = personVersion + " Person dev"
		flags     = scope + " --watch"
		read      = " --read-dependency=" + gvk + ",site"
		list      = " --list-dependency=" + gvk
		bypass    = " --bypass-static-cache=" + gvk
		discovery = "/apis/lab.example/v1"
		cursor    = "token+=/?"
	)
	t.Run("read-and-retry", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", flags+read+bypass+" --max-attempts=2 --retry-base-ms=80", true)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("roots"))
		r := a.scopedWatches(map[string]watchScope{"roots": {people, false}})["roots"]
		// The key exists in the watch snapshot. A bypass must still read it
		// on every attempt with the same credentials as the root GET.
		r.sendEvent("ADDED", ownerRoot("site"))
		a.get("site").reject(404)
		p := indexedPerson("kai", "2", "")
		r.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		failed := a.get("site")
		begin := time.Now()
		failed.reject(403)
		retry := a.get("kai")
		checkDelay(t, begin, 60*time.Millisecond, 2*time.Second)
		retry.ok(p)
		a.get("site").ok(indexedPerson("site", "3", ""))
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("root-identity", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", flags+bypass+read, false)
		a.discover(discovery, groupDiscovery, people)
		a.expect("GET", people, nil).ok(personList("roots"))
		r := a.scopedWatches(map[string]watchScope{"roots": {people, false}})["roots"]
		r.sendEvent("ADDED", ownerRoot("kai"))
		replacement := indexedPerson("kai", "2", "")
		replacement["metadata"].(object)["uid"] = "replacement"
		a.get("kai").ok(replacement)
		r.sendEvent("MODIFIED", replacement)
		a.get("kai").ok(replacement)
		a.get("site").reject(404)
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("list-per-namespace", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", personVersion+" Person * --watch --list-page-size=4"+list+bypass, false)
		a.discover(discovery, groupDiscovery, allPeople)
		a.expect("GET", allPeople, url.Values{"limit": {"4"}}).ok(personList("roots"))
		r := a.scopedWatches(map[string]watchScope{"roots": {allPeople, false}})["roots"]
		for _, ns := range []string{"dev", "prod"} {
			b := scopedPeople(a, ns)
			p := inNamespace(ns, ownerRoot("kai"))
			r.sendEvent("ADDED", p)
			b.get("kai").ok(p)
			page := personList("items", p)
			page["kind"] = "PersonList"
			page["metadata"].(object)["continue"] = cursor
			b.expect("GET", b.root, nil).ok(page)
			next := personList("items", inNamespace(ns, ownerRoot("other")))
			next["kind"] = "PersonList"
			b.expect("GET", b.root, url.Values{"continue": {cursor}}).ok(next)
		}
		stopManager(a, syscall.SIGTERM, r)
	})
	for name, options := range map[string]string{
		"unpaired": flags + bypass, "one-shot": scope + read + bypass,
		"distinct":  flags + " --read-dependency=v1,ConfigMap,site --bypass-static-cache=v1,ConfigMap",
		"mismatch":  flags + list + " --bypass-static-cache=v1,ConfigMap",
		"duplicate": flags + read + bypass + bypass,
		"combined":  flags + read + bypass + " --bypass-cache=" + gvk,
		"watch":     flags + " --watch-dependency=v1,ConfigMap,site" + bypass,
		"projected": flags + list + bypass + " --metadata-only",
		"labels":    flags + read + " --selector=team=red" + bypass,
		"fields":    flags + list + bypass + " --field-selector=metadata.name=site",
		"extra":     flags + read + bypass + ",site",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "requests", options, false).finish(true) })
	}
}
