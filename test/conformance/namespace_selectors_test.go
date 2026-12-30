package conformance

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"syscall"
	"testing"
)

type namespaceFeed struct{ path, labels, fields string }

func namespaceQuery(f namespaceFeed) url.Values {
	q := url.Values{}
	if f.labels != "" {
		q.Set("labelSelector", f.labels)
	}
	if f.fields != "" {
		q.Set("fieldSelector", f.fields)
	}
	return q
}

// Streaming snapshots have no RV. Use distinct paths to identify those
// feeds, and the per-snapshot cursor on ordinary or resumed watches.
func namespaceStreams(a *reconcileAPI, want map[string]namespaceFeed, initial bool) map[string]request {
	a.t.Helper()
	return namespaceStreamsWithBookmarks(a, want, initial, nil)
}

func namespaceStreamsWithBookmarks(a *reconcileAPI, want map[string]namespaceFeed, initial bool, disabled map[string]bool) map[string]request {
	a.t.Helper()
	w := map[string]request{}
	for len(w) < len(want) {
		r := a.receive("GET", "namespace watch")
		id := r.URL.Query().Get("resourceVersion")
		if initial {
			id = r.URL.Path
		}
		f, ok := want[id]
		if !ok || w[id].Request != nil || r.Method != "GET" || r.URL.Path != f.path {
			a.t.Fatalf("unexpected %s %s", r.Method, r.URL)
		}
		q := namespaceQuery(f)
		q.Set("watch", "true")
		if !disabled[id] {
			q.Set("allowWatchBookmarks", "true")
		}
		if initial {
			q.Set("sendInitialEvents", "true")
			q.Set("resourceVersionMatch", "NotOlderThan")
		} else {
			q.Set("resourceVersion", id)
		}
		a.checkRequest(r, q)
		r.ResponseWriter.(http.Flusher).Flush()
		w[id] = r
	}
	return w
}
func stopNamespaceStreams(a *reconcileAPI, w map[string]request) {
	a.t.Helper()
	var held []request
	for _, r := range w {
		held = append(held, r)
	}
	stopManager(a, syscall.SIGTERM, held...)
}

func TestManagerNamespaceSelectors(t *testing.T) {
	binary := clientBinary(t)
	const (
		manager      = "--controller=dev-sync,lab.example/v1,Person,dev+qa,message" + sharedFlags
		discovery    = "/apis/lab.example/v1"
		root         = "dev-sync,lab.example/v1,Person,"
		config       = "dev-sync,v1,ConfigMap,"
		labels       = "--namespace-label-selector="
		fields       = "--namespace-field-selector="
		genericLabel = "--watch-label-selector="
		genericField = "--watch-field-selector="
		enabled      = label + "=true"
		qaPeople     = discovery + "/namespaces/qa/people"
		qaConfigs    = "/api/v1/namespaces/qa/configmaps"
		team         = "team in (api, ops),stage!=old"
		filter       = `metadata.name!=old,spec.key=a\,b\=c +&?`
	)
	// Every supplied selector is one argv value, including spaces and commas.
	start := func(t *testing.T, args string, selectors ...string) *reconcileAPI {
		t.Helper()
		q := startScripted(t, binary, func(s *httptest.Server) []string {
			s.Start()
			argv := []string{"manager", strings.TrimPrefix(s.URL, "http://127.0.0.1:")}
			return append(append(argv, strings.Fields(args)...), selectors...)
		})
		return &reconcileAPI{queueAPI: q}
	}
	type feed = namespaceFeed
	query, streams, stop := namespaceQuery, namespaceStreams, stopNamespaceStreams
	t.Run("independent-overrides-and-expiry", func(t *testing.T) {
		a := start(t, manager+" --list-page-size=1", labels+root+"dev,"+team, genericField+root+"metadata.name!=ignored", fields+root+"qa,"+filter, genericLabel+root+"stage=default")
		a.discover(discovery, groupDiscovery, people)
		dev := feed{people, enabled + "," + team, "metadata.name!=ignored"}
		qa := feed{qaPeople, enabled + ",stage=default", filter}
		page := func(f feed, cursor string) request {
			q := query(f)
			q.Set("limit", "1")
			if cursor != "" {
				q.Set("continue", cursor)
			}
			return a.expect("GET", f.path, q)
		}
		page(dev, "").ok(personList("dev"))
		first := personList("qa")
		first["metadata"].(object)["continue"] = "p+/="
		page(qa, "").ok(first)
		page(qa, "p+/=").reject(503)
		page(qa, "p+/=").ok(personList("qa"))
		w := streams(a, map[string]feed{"dev": dev, "qa": qa}, false)
		w["qa"].sendEvent("ERROR", exchange{}.reject(410).response)
		close(w["qa"].done)
		page(qa, "").ok(personList("fresh"))
		w["qa"] = streams(a, map[string]feed{"fresh": qa}, false)["fresh"]
		p := inNamespace("qa", personObject("kai", "4", object{"message": "changed"}, nil))
		w["qa"].sendEvent("ADDED", p)
		scopedPeople(a, "qa").patch("kai", "4", object{key: "changed"}).ok(p)
		stop(a, w)
	})
	t.Run("streaming-secondary", func(t *testing.T) {
		const mapped = " --map=dev-sync,v1,ConfigMap,metadata.name,spec.binding.keys"
		a := start(t, manager+mapped+" --watch-list", labels+root+"qa,tier=a", genericLabel+config+"owner=ops", genericField+config+"metadata.name!=old", fields+config+"dev,metadata.name=site", labels+config+"qa,"+team)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		want := map[string]feed{
			people: {people, enabled, ""}, qaPeople: {qaPeople, enabled + ",tier=a", ""},
			configsPath: {configsPath, "owner=ops", "metadata.name=site"}, qaConfigs: {qaConfigs, team, "metadata.name!=old"},
		}
		w := streams(a, want, true)
		p := inNamespace("qa", indexedPerson("kai", "1", "site"))
		w[qaPeople].sendEvent("ADDED", p)
		for path, r := range w {
			version, kind := personVersion, "Person"
			if path == configsPath || path == qaConfigs {
				version, kind = "v1", "ConfigMap"
			}
			r.sendEvent("BOOKMARK", object{"apiVersion": version, "kind": kind, "metadata": object{"resourceVersion": "2", "annotations": object{"k8s.io/initial-events-end": "true"}}})
		}
		w[qaConfigs].sendEvent("ADDED", inNamespace("qa", indexedConfig("site", "3")))
		scopedPeople(a, "qa").get("kai").ok(p)
		close(w[qaConfigs].done)
		w[qaConfigs] = streams(a, map[string]feed{"3": want[qaConfigs]}, false)["3"]
		stop(a, w)
	})
	t.Run("explicit-secondary-scope", func(t *testing.T) {
		const explicit = " --map-from=dev-sync,v1,ConfigMap,dev+qa,metadata.name,spec.binding.keys"
		a := start(t, devController+sharedFlags+explicit, labels+config+"dev,team=blue", fields+config+"qa,metadata.name=site")
		a.discover(discovery, groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		p := indexedPerson("kai", "1", "site")
		a.page("").ok(personList("root", p))
		dev, qa := feed{configsPath, "team=blue", ""}, feed{qaConfigs, "", "metadata.name=site"}
		a.expect("GET", configsPath, query(dev)).ok(snapshot("dev").response)
		a.expect("GET", qaConfigs, query(qa)).ok(snapshot("qa").response)
		w := streams(a, map[string]feed{"root": {people, enabled, ""}, "dev": dev, "qa": qa}, false)
		w["qa"].sendEvent("ADDED", inNamespace("qa", indexedConfig("site", "2")))
		a.get("kai").ok(p)
		stop(a, w)
	})
	for mode, second := range map[string]string{"share": "team=blue", "split": "team=green"} {
		t.Run("overlap-"+mode, func(t *testing.T) {
			const peer = " --controller=peer,lab.example/v1,Person,qa+prod,owner"
			a := start(t, manager+peer, genericLabel+root+"stage=common", labels+root+"qa,team=blue", genericLabel+"peer,lab.example/v1,Person,"+second)
			for range 2 {
				a.discover(discovery, groupDiscovery, people)
			}
			want := map[string]feed{}
			list := func(rv, path, extra string) {
				f := feed{path, enabled + "," + extra, ""}
				a.expect("GET", path, query(f)).ok(personList(rv))
				want[rv] = f
			}
			list("dev", people, "stage=common")
			list("qa", qaPeople, "team=blue")
			if mode == "split" {
				list("peer-qa", qaPeople, second)
			}
			list("prod", prodPeople, second)
			w := streams(a, want, false)
			// A single shared QA feed must notify the second registration.
			// The message policy is converged and only owner needs a write.
			p := inNamespace("qa", ownerRoot("kai"))
			p["spec"].(object)["owner"] = "team"
			w["qa"].sendEvent("ADDED", p)
			if mode == "split" {
				w["peer-qa"].sendEvent("ADDED", p)
			}
			scopedPeople(a, "qa").patch("kai", "1", object{ownerKey: "team"}).ok(p)
			stop(a, w)
		})
	}
	const known = labels + root + "dev,x=y"
	// A wildcard source may now split off a concrete namespace. The
	// fallback must exclude it even when no generic selector was supplied.
	t.Run("wildcard-source", func(t *testing.T) {
		a := start(t, allController+sharedFlags, known)
		a.discover(discovery, groupDiscovery, allPeople)
		dev := feed{people, enabled + ",x=y", ""}
		other := feed{allPeople, enabled, "metadata.namespace!=dev"}
		a.expect("GET", dev.path, query(dev)).ok(personList("dev"))
		a.expect("GET", other.path, query(other)).ok(personList("other"))
		stop(a, streams(a, map[string]feed{"dev": dev, "other": other}, false))
	})
	for mode, args := range map[string][]string{
		"unknown":             {manager, labels + "other,lab.example/v1,Person,dev,x=y"},
		"unused":              {manager, fields + config + "dev,metadata.name=site"},
		"missing-namespace":   {manager, labels + root + "x=y"},
		"empty-namespace":     {manager, labels + root + ",x=y"},
		"outside":             {manager, labels + root + "prod,x=y"},
		"cluster":             {clusterController + sharedFlags, labels + "cluster-sync,v1,Namespace,dev,x=y"},
		"wildcard":            {manager, labels + root + "*,x=y"},
		"singleton":           {devController + sharedFlags, known},
		"dynamic":             {manager + watchValueFlag, labels + config + "dev,x=y"},
		"singleton-secondary": {manager + " --map-from=dev-sync,v1,ConfigMap,dev,metadata.name,spec.binding.keys", labels + config + "dev,x=y"},
		"duplicate-label":     {manager, known, labels + root + "dev,b=c"},
		"duplicate-field":     {manager, fields + root + "dev,x=y", fields + root + "dev,a=b"},
		"label":               {manager, labels + root + "qa,x in (a,b"},
		"field":               {manager, fields + root + "qa,x=y,,a=b"},
		"empty":               {manager, fields + root + "qa,"},
		"empty-label":         {manager, labels + root + "qa,   "},
	} {
		t.Run("invalid-"+mode, func(t *testing.T) { start(t, args[0], args[1:]...).finish(true) })
	}
}
