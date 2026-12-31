package conformance

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestManagerCacheDefaults(t *testing.T) {
	binary := clientBinary(t)
	const (
		manager      = devController + sharedFlags
		group        = "/apis/lab.example/v1"
		core         = "/api/v1"
		root         = "dev-sync,lab.example/v1,Person,"
		config       = "dev-sync,v1,ConfigMap,"
		enabled      = label + "=true"
		labelFlag    = "--default-label-selector="
		fieldFlag    = "--default-field-selector="
		team         = "team=prod"
		field        = "metadata.name!=old"
		defaultLabel = labelFlag + team
		defaultField = fieldFlag + field
	)
	type feed = namespaceFeed
	start := func(t *testing.T, args string, options ...string) *reconcileAPI {
		t.Helper()
		q := startScripted(t, binary, func(s *httptest.Server) []string {
			s.Start()
			argv := []string{"manager", strings.TrimPrefix(s.URL, "http://127.0.0.1:")}
			return append(append(argv, strings.Fields(args)...), options...)
		})
		return &reconcileAPI{queueAPI: q}
	}
	page := func(a *reconcileAPI, f feed) request {
		a.t.Helper()
		return a.expect("GET", f.path, namespaceQuery(f))
	}
	t.Run("pages-expiry-and-snapshot-write", func(t *testing.T) {
		const labels = "lab.example/zone in (east, west),stage!=old"
		const fields = `metadata.name!=old,spec.route_id=a\,b\=v2\\a +&?`
		a := start(t, manager+" --list-page-size=1", labelFlag+labels, fieldFlag+fields)
		a.discover(group, groupDiscovery, people)
		f := feed{people, enabled + "," + labels, fields}
		for _, rv := range []string{"initial", "fresh"} {
			q := namespaceQuery(f)
			q.Set("limit", "1")
			list := personList(rv)
			list["metadata"].(object)["continue"] = "p+/="
			a.expect("GET", people, q).ok(list)
			q.Set("continue", "p+/=")
			a.expect("GET", people, q).ok(personList(rv))
			w := namespaceStreams(a, map[string]feed{rv: f}, false)
			if rv == "initial" {
				w[rv].sendEvent("ERROR", exchange{}.reject(410).response)
				close(w[rv].done)
				continue
			}
			p := personObject("kai", "9", object{"message": "ok"}, nil)
			w[rv].sendEvent("ADDED", p)
			a.patch("kai", "9", object{key: "ok"}).ok(p)
			stopNamespaceStreams(a, w)
		}
	})
	for name, option := range map[string]string{"label": defaultLabel, "field": defaultField} {
		t.Run("cluster-"+name, func(t *testing.T) {
			a := start(t, "--controller=reader,v1,Namespace,-,requests"+sharedFlags, option)
			a.discover(core, coreDiscovery, namespaces)
			f := feed{path: namespaces}
			if name == "label" {
				f.labels = team
			} else {
				f.fields = field
			}
			page(a, f).ok(object{"apiVersion": "v1", "kind": "NamespaceList", "metadata": object{"resourceVersion": "ns"}, "items": []object{}})
			w := namespaceStreams(a, map[string]feed{"ns": f}, false)
			ns := object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"uid": "uid-1", "name": "dev", "resourceVersion": "1", "labels": object{"team": "prod"}}}
			w["ns"].sendEvent("ADDED", ns)
			a.get("dev").ok(ns)
			stopNamespaceStreams(a, w)
		})
	}
	t.Run("selected-namespace-kind-defaults", func(t *testing.T) {
		const selected = "--controller=dev-sync,lab.example/v1,Person,dev+qa,message" + sharedFlags
		const count = " --cache-count=dev-sync,v1,ConfigMap,metadata.name,spec.binding.keys --metadata-only=dev-sync,v1,ConfigMap"
		a := start(t, selected+count,
			"--namespace-field-selector="+root+"qa,metadata.name=kai",
			"--watch-label-selector="+root+"team=kind",
			"--watch-field-selector="+config+"metadata.name!=hidden",
			"--namespace-label-selector="+config+"dev,team=local", defaultLabel, defaultField)
		a.discover(group, groupDiscovery, people)
		a.discover(core, coreDiscovery, people)
		want := map[string]feed{
			"dev":     {people, enabled + ",team=kind", field},
			"qa":      {group + "/namespaces/qa/people", enabled + ",team=kind", "metadata.name=kai"},
			"dev-map": {configsPath, "team=local", "metadata.name!=hidden"},
			"qa-map":  {core + "/namespaces/qa/configmaps", team, "metadata.name!=hidden"},
		}
		for _, ns := range []string{"dev", "qa"} {
			page(a, want[ns]).ok(personList(ns))
		}
		for _, ns := range []string{"dev", "qa"} {
			rv := ns + "-map"
			m := partialObject(inNamespace(ns, indexedConfig("site", "1")))
			expectAccept(t, page(a, want[rv]), acceptPartialList).ok(partialList(rv, m))
		}
		w := namespaceStreams(a, want, false)
		for _, ns := range []string{"dev", "qa"} {
			expectAccept(t, w[ns+"-map"], acceptPartial)
			p := inNamespace(ns, indexedPerson("kai", "2", "site"))
			b := scopedPeople(a, ns)
			w[ns].sendEvent("ADDED", p)
			b.get("kai").ok(p)
			b.patch("kai", "2", object{key: "1"}).ok(p)
		}
		stopNamespaceStreams(a, w)
	})
	t.Run("wildcard-excludes-only-concrete-slices", func(t *testing.T) {
		a := start(t, allController+sharedFlags,
			"--namespace-field-selector="+root+"qa,metadata.name=kai",
			"--namespace-label-selector="+root+"dev,team=local",
			"--namespace-label-selector="+root+"*,team=rest", defaultField, defaultLabel)
		a.discover(group, groupDiscovery, allPeople)
		want := map[string]feed{
			"d":     {people, enabled + ",team=local", field},
			"q":     {group + "/namespaces/qa/people", enabled + "," + team, "metadata.name=kai"},
			"other": {allPeople, enabled + ",team=rest", "metadata.namespace!=dev,metadata.namespace!=qa," + field},
		}
		for _, rv := range []string{"d", "q", "other"} {
			page(a, want[rv]).ok(personList(rv))
		}
		stopNamespaceStreams(a, namespaceStreams(a, want, false))
	})
	t.Run("streaming-root-and-owned-kind", func(t *testing.T) {
		a := start(t, manager+" --watch-list "+ownsDeployment, defaultLabel, defaultField, "--watch-field-selector=dev-sync,apps/v1,Deployment,metadata.name=app")
		a.discover(group, groupDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		w := namespaceStreams(a, map[string]feed{
			people:         {people, enabled + "," + team, field},
			deploymentPath: {deploymentPath, team, "metadata.name=app"},
		}, true)
		p := ownerRoot("kai")
		w[people].sendEvent("ADDED", p)
		for path, r := range w {
			version, kind := personVersion, "Person"
			if path == deploymentPath {
				version, kind = "apps/v1", "Deployment"
			}
			r.sendEvent("BOOKMARK", object{"apiVersion": version, "kind": kind, "metadata": object{"resourceVersion": "2", "annotations": object{"k8s.io/initial-events-end": "true"}}})
		}
		w[deploymentPath].sendEvent("ADDED", ownedItem("Deployment", "app", "3", controllerRef(p)))
		a.get("kai").ok(p)
		stopNamespaceStreams(a, w)
	})
	// An explicit override equal to the manager default may share. A difference
	// in either dimension must keep independent handlers and data stores.
	first := feed{configsPath, team, field}
	for mode, second := range map[string]feed{
		"same": first, "label": {configsPath, "team=qa", field}, "field": {configsPath, team, "metadata.name=site"},
	} {
		options := func(peer string) []string {
			source := peer + ",v1,ConfigMap,"
			flags := []string{defaultField, defaultLabel}
			if mode != "field" {
				flags = append(flags, "--watch-label-selector="+source+second.labels)
			}
			if mode != "label" {
				flags = append(flags, "--watch-field-selector="+source+second.fields)
			}
			return flags
		}
		t.Run("static-"+mode, func(t *testing.T) {
			const flags = " --owns=dev-sync,v1,ConfigMap --map=owners,v1,ConfigMap,metadata.name,spec.binding.keys"
			a := start(t, manager+" "+ownerController+flags, options("owners")...)
			for range 2 {
				a.discover(group, groupDiscovery, people)
				a.discover(core, coreDiscovery, people)
			}
			rootFeed := feed{people, enabled + "," + team, field}
			x, y := ownerRoot("alex"), indexedPerson("blair", "2", "site")
			page(a, rootFeed).ok(personList("roots", x, y))
			page(a, first).ok(snapshot("first").response)
			want := map[string]feed{"roots": rootFeed, "first": first}
			if first != second {
				page(a, second).ok(snapshot("second").response)
				want["second"] = second
			}
			w := namespaceStreams(a, want, false)
			c := indexedConfig("site", "3")
			c["metadata"].(object)["ownerReferences"] = []object{controllerRef(x)}
			w["first"].sendEvent("ADDED", c)
			if first == second {
				a.ownedRequests(nil, x, y)
			} else {
				a.get("alex").ok(x)
				w["second"].sendEvent("ADDED", c)
				a.get("blair").ok(y)
			}
			stopNamespaceStreams(a, w)
		})
		t.Run("dynamic-"+mode, func(t *testing.T) {
			const peer = " --controller=peer,apps/v1,Deployment,dev,message --watch-value=peer,v1,ConfigMap,spec.source.keys,data.value"
			a := start(t, manager+watchValueFlag+peer, options("peer")...)
			a.discover(group, groupDiscovery, people)
			a.discover("/apis/apps/v1", appsDiscovery, people)
			b := *a
			b.root = deploymentPath
			want := map[string]feed{"roots": {people, enabled + "," + team, field}, "deploys": {deploymentPath, enabled + "," + team, field}}
			page(a, want["roots"]).ok(personList("roots"))
			page(a, want["deploys"]).ok(ownedList("Deployment", "deploys"))
			w := namespaceStreams(a, want, false)
			load := func(api *reconcileAPI, name string, p object, f feed, rv string) {
				t.Helper()
				api.discover(core, coreDiscovery, api.root)
				page(api, f).ok(snapshot(rv, dynamicConfig("site", "2", rv)).response)
				read, stream := api.receive("GET", "live root"), api.receive("GET", "watch")
				if read.URL.Path == configsPath {
					read, stream = stream, read
				}
				if read.Method != "GET" || read.URL.Path != api.root+"/"+name || stream.Method != "GET" || stream.URL.Path != configsPath {
					t.Fatalf("unexpected %s %s and %s %s", read.Method, read.URL, stream.Method, stream.URL)
				}
				api.checkRequest(read, nil)
				q := namespaceQuery(f)
				q.Set("watch", "true")
				q.Set("allowWatchBookmarks", "true")
				q.Set("resourceVersion", rv)
				api.checkRequest(stream, q)
				stream.ResponseWriter.(http.Flusher).Flush()
				w[rv] = stream
				read.ok(p)
			}
			p := indexedPerson("kai", "1", "site")
			w["roots"].sendEvent("ADDED", p)
			load(a, "kai", p, first, "first")
			a.patch("kai", "1", object{key: "first"}).ok(p)
			d := indexedDeployment("peer", "3", "site")
			d["metadata"].(object)["labels"] = object{label: "true"}
			w["deploys"].sendEvent("ADDED", d)
			value := "first"
			if first != second {
				value = "second"
				load(&b, "peer", d, second, value)
			}
			b.patch("peer", "3", object{key: value}).ok(d)
			stopNamespaceStreams(a, w)
		})
	}
	for name, options := range map[string][]string{
		"empty-label": {labelFlag}, "empty-field": {fieldFlag}, "blank-label": {labelFlag + "  "},
		"duplicate-label": {defaultLabel, defaultLabel}, "duplicate-field": {defaultField, fieldFlag + "metadata.name=site"},
		"bad-label": {labelFlag + "BAD_prefix/team=blue"}, "unclosed-set": {labelFlag + "team in (red,blue"},
		"field-no-op": {fieldFlag + "metadata.name"}, "field-escape": {fieldFlag + `a=bad\q`}, "field-trailing": {fieldFlag + "a=b,"},
	} {
		t.Run("invalid-"+name, func(t *testing.T) { start(t, manager, options...).finish(true) })
	}
	for name, args := range map[string]string{"one-shot": devController, "unshared": devController + informerFlags, "uncached": devController + " --watch --share-informers"} {
		for dimension, flag := range map[string]string{"label": defaultLabel, "field": defaultField} {
			t.Run("invalid-"+name+"-"+dimension, func(t *testing.T) { start(t, args, flag).finish(true) })
		}
	}
}
