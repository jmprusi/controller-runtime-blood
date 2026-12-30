package conformance

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"syscall"
	"testing"
)

func TestWatchSelectors(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope   = personVersion + " Person dev"
		path    = "/apis/lab.example/v1"
		root    = "dev-sync,lab.example/v1,Person,"
		config  = "dev-sync,v1,ConfigMap,"
		labels  = "--watch-label-selector="
		fields  = "--watch-field-selector="
		builtIn = label + "=true"
		extra   = "lab.example/zone in (east, west),stage!=old"
		filter  = `metadata.name==kai,spec.route_id!=east\,west\=v2\\a +&?,spec.empty=`
	)
	// Preserve spaces, escaped punctuation and empty arguments exactly.
	start := func(t *testing.T, command, args string, selectors ...string) *reconcileAPI {
		t.Helper()
		a := &reconcileAPI{}
		a.queueAPI = startScripted(t, binary, func(s *httptest.Server) []string {
			s.Start()
			argv := []string{command, strings.TrimPrefix(s.URL, "http://127.0.0.1:")}
			return append(append(argv, strings.Fields(args)...), selectors...)
		})
		return a
	}
	type selection struct{ path, label, field string }
	query := func(s selection, rv string) url.Values {
		q := url.Values{}
		if s.label != "" {
			q.Set("labelSelector", s.label)
		}
		if s.field != "" {
			q.Set("fieldSelector", s.field)
		}
		if rv != "" {
			q.Set("watch", "true")
			q.Set("allowWatchBookmarks", "true")
			q.Set("resourceVersion", rv)
		}
		return q
	}
	// A resourceVersion identifies the expected feed, even for multiple
	// concurrent watches at the same URL with different selectors.
	streams := func(a *reconcileAPI, want map[string]selection) map[string]request {
		a.t.Helper()
		out := map[string]request{}
		for len(out) < len(want) {
			r := a.receive("GET", "selected watch")
			rv := r.URL.Query().Get("resourceVersion")
			s, ok := want[rv]
			if !ok || r.Method != "GET" || r.URL.Path != s.path || out[rv].Request != nil {
				a.t.Fatalf("unexpected %s %s", r.Method, r.URL)
			}
			a.checkRequest(r, query(s, rv))
			r.ResponseWriter.(http.Flusher).Flush()
			out[rv] = r
		}
		return out
	}
	t.Run("root-pages-retry-and-relist", func(t *testing.T) {
		a := start(t, "manager", devController+" --watch --list-page-size=1", labels+root+extra, fields+root+filter)
		a.discover(path, groupDiscovery, people)
		s := selection{people, builtIn + "," + extra, filter}
		page := func(cursor string) request {
			q := query(s, "")
			q.Set("limit", "1")
			if cursor != "" {
				q.Set("continue", cursor)
			}
			return a.expect("GET", people, q)
		}
		for _, rv := range []string{"first", "fresh"} {
			p := personList(rv)
			p["metadata"].(object)["continue"] = "p+/="
			page("").ok(p)
			if rv == "first" {
				page("p+/=").reject(503)
			}
			page("p+/=").ok(personList(rv))
			if rv == "first" {
				a.expect("GET", people, query(s, rv)).reject(429)
				a.expect("GET", people, query(s, rv)).reject(410)
			}
		}
		r := a.expect("GET", people, query(s, "fresh"))
		p := personObject("kai", "3", object{"message": "changed"}, nil)
		p["metadata"].(object)["uid"] = "id"
		r.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.patch("kai", "3", object{key: "changed"}).ok(p)
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("requests-metadata", func(t *testing.T) {
		a := start(t, "requests", scope+" --watch --metadata-only", "--selector="+extra, "--field-selector="+filter)
		a.discover(path, groupDiscovery, people)
		s := selection{people, extra, filter}
		expectAccept(t, a.expect("GET", people, query(s, "")), acceptPartialList).ok(partialList("items"))
		r := expectAccept(t, a.expect("GET", people, query(s, "items")), acceptPartial)
		p := partialObject(ownerRoot("kai"))
		r.sendEvent("ADDED", p)
		expectAccept(t, a.get("kai"), acceptPartial).ok(p)
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("cache-count-metadata", func(t *testing.T) {
		const cache = " --cache-count=dev-sync,v1,ConfigMap,metadata.name,spec.binding.keys --metadata-only=dev-sync,v1,ConfigMap"
		a := start(t, "manager", devController+sharedFlags+cache, labels+config+extra, fields+config+"metadata.name=site")
		a.discover(path, groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		a.page("").ok(personList("roots"))
		s := selection{configsPath, extra, "metadata.name=site"}
		expectAccept(t, a.expect("GET", configsPath, query(s, "")), acceptPartialList).ok(partialList("configs", partialObject(indexedConfig("site", "1"))))
		w := streams(a, map[string]selection{"roots": {people, builtIn, ""}, "configs": s})
		expectAccept(t, w["configs"], acceptPartial)
		p := indexedPerson("kai", "2", "site")
		w["roots"].sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.patch("kai", "2", object{key: "1"}).ok(p)
		stopManager(a, syscall.SIGTERM, w["roots"], w["configs"])
	})
	for mode, second := range map[string]selection{
		"shared":      {configsPath, "stage=prod", "metadata.name=site"},
		"split-label": {configsPath, "stage=dev", "metadata.name=site"},
		"split-field": {configsPath, "stage=prod", "metadata.name!=old"},
	} {
		first := selection{configsPath, "stage=prod", "metadata.name=site"}
		filters := func(peer string) []string {
			source := peer + ",v1,ConfigMap,"
			return []string{labels + config + first.label, fields + config + first.field, fields + source + second.field, labels + source + second.label}
		}
		t.Run("static-"+mode, func(t *testing.T) {
			const flags = " --owns=dev-sync,v1,ConfigMap --map=owners,v1,ConfigMap,metadata.name,spec.binding.keys"
			a := start(t, "manager", devController+" "+ownerController+sharedFlags+flags, filters("owners")...)
			for range 2 {
				a.discover(path, groupDiscovery, people)
				a.discover("/api/v1", coreDiscovery, people)
			}
			x, y := ownerRoot("alex"), indexedPerson("blair", "2", "site")
			a.page("").ok(personList("roots", x, y))
			a.expect("GET", configsPath, query(first, "")).ok(snapshot("first").response)
			want := map[string]selection{"roots": {people, builtIn, ""}, "first": first}
			if first != second {
				a.expect("GET", configsPath, query(second, "")).ok(snapshot("second").response)
				want["second"] = second
			}
			w := streams(a, want)
			c := indexedConfig("site", "3")
			c["metadata"].(object)["ownerReferences"] = []object{controllerRef(x)}
			w["first"].sendEvent("ADDED", c)
			if first == second {
				a.ownedRequests(nil, x, y)
				stopManager(a, syscall.SIGTERM, w["roots"], w["first"])
			} else {
				a.get("alex").ok(x)
				w["second"].sendEvent("ADDED", c)
				a.get("blair").ok(y)
				stopManager(a, syscall.SIGTERM, w["roots"], w["first"], w["second"])
			}
		})
		t.Run("dynamic-"+mode, func(t *testing.T) {
			const peer = " --controller=peer,apps/v1,Deployment,dev,message --watch-value=peer,v1,ConfigMap,spec.source.keys,data.value"
			a := start(t, "manager", devController+sharedFlags+watchValueFlag+peer, filters("peer")...)
			a.discover(path, groupDiscovery, people)
			a.discover("/apis/apps/v1", appsDiscovery, people)
			b := *a
			b.root = deploymentPath
			a.page("").ok(personList("people"))
			b.page("").ok(ownedList("Deployment", "deploys"))
			w := a.scopedWatches(map[string]watchScope{"people": {people, true}, "deploys": {deploymentPath, true}})
			load := func(a *reconcileAPI, name string, p object, s selection, rv string) request {
				t.Helper()
				a.discover("/api/v1", coreDiscovery, a.root)
				a.expect("GET", configsPath, query(s, "")).ok(snapshot(rv, dynamicConfig("site", rv, rv)).response)
				live, r := a.receive("GET", "live root"), a.receive("GET", "watch")
				if live.URL.Path == configsPath {
					live, r = r, live
				}
				if live.Method != "GET" || r.Method != "GET" || live.URL.Path != a.root+"/"+name || r.URL.Path != configsPath {
					t.Fatalf("unexpected %s %s", live.URL, r.URL)
				}
				a.checkRequest(live, nil)
				a.checkRequest(r, query(s, rv))
				r.ResponseWriter.(http.Flusher).Flush()
				live.ok(p)
				return r
			}
			p := indexedPerson("kai", "1", "site")
			w["people"].sendEvent("ADDED", p)
			left := load(a, "kai", p, first, "first")
			a.patch("kai", "1", object{key: "first"}).ok(p)
			dep := indexedDeployment("peer", "2", "site")
			dep["metadata"].(object)["labels"] = object{label: "true"}
			w["deploys"].sendEvent("ADDED", dep)
			if first == second {
				b.patch("peer", "2", object{key: "first"}).ok(dep)
				stopManager(a, syscall.SIGTERM, w["people"], w["deploys"], left)
			} else {
				right := load(&b, "peer", dep, second, "second")
				b.patch("peer", "2", object{key: "second"}).ok(dep)
				stopManager(a, syscall.SIGTERM, w["people"], w["deploys"], left, right)
			}
		})
	}
	t.Run("manager-one-shot", func(t *testing.T) {
		a := start(t, "manager", devController, fields+root+"spec.node-id=a", labels+root+"live")
		a.discover(path, groupDiscovery, people)
		a.expect("GET", people, url.Values{"fieldSelector": {"spec.node-id=a"}, "labelSelector": {builtIn + ",live"}}).ok(personList("1", ownerRoot("kai")))
		a.get("kai").reject(404)
		a.finish(false)
	})
	t.Run("requests-one-shot", func(t *testing.T) {
		a := start(t, "requests", scope, "--field-selector=spec.node-id=,metadata.name!=old")
		a.discover(path, groupDiscovery, people)
		a.expect("GET", people, url.Values{"fieldSelector": {"spec.node-id=,metadata.name!=old"}}).ok(personList("1", ownerRoot("kai")))
		a.get("kai").reject(404)
		a.finish(false)
	})
	for name, f := range map[string]string{
		"empty": "", "no-op": "metadata.name", "empty-key": "=x", "path": ".a=b", "trailing": "a.=b", "segment": "a..b=x", "slash": "a/b=x", "index": "a[0]=x",
		"space": "a =b", "term": "x=y,,b=c", "leading-comma": ",x=y", "trailing-comma": "x=y,", "op": "x>3", "equals": "x=y=z", "escape": `x=bad\q`, "end-escape": `x=bad\`,
		"newline": "a=b\nc", "cr": "a=b\rc",
	} {
		t.Run("invalid-field-"+name, func(t *testing.T) { start(t, "manager", devController+sharedFlags, fields+root+f).finish(true) })
	}
	for name, extra := range map[string][]string{
		"empty": {labels + root}, "bad-label": {labels + root + "BAD_prefix/team=blue"}, "broken-set": {labels + root + "env in (a,b"},
		"empty-label": {labels + root + "   "}, "unknown": {labels + "bad,v1,ConfigMap,x=y"}, "missing-source": {labels + config + "x=y"},
		"malformed": {fields + "dev-sync,v1,ConfigMap"}, "duplicate-fields": {fields + root + "x=y", fields + root + "a=b"},
		"duplicate-labels": {labels + root + "a=b", labels + root + "x=y"},
	} {
		t.Run("invalid-"+name, func(t *testing.T) { start(t, "manager", devController+sharedFlags, extra...).finish(true) })
	}
	for name, f := range map[string]string{"empty": "", "op": "spec.node>1", "duplicate": "a=b --field-selector=b=c"} {
		t.Run("invalid-request-"+name, func(t *testing.T) { start(t, "requests", scope+" --field-selector="+f).finish(true) })
	}
}
