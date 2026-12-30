package conformance

import (
	"fmt"
	"strings"
	"syscall"
	"testing"
)

func TestManagerWatchBookmarks(t *testing.T) {
	binary := clientBinary(t)
	const (
		manager  = devController + sharedFlags
		all      = allController + sharedFlags
		selected = "--controller=dev-sync,lab.example/v1,Person,dev+qa,message" + sharedFlags
		group    = "/apis/lab.example/v1"
		core     = "/api/v1"
		root     = "dev-sync,lab.example/v1,Person,"
		config   = "dev-sync,v1,ConfigMap,"
		global   = " --default-watch-bookmarks="
		kind     = " --watch-bookmarks="
		ns       = " --namespace-watch-bookmarks="
		filter   = label + "=true"
		qaPeople = group + "/namespaces/qa/people"
	)
	type feed = namespaceFeed
	person := feed{people, filter, ""}
	ordinary := func(a *reconcileAPI, rv string, enabled bool) request {
		a.t.Helper()
		return namespaceStreamsWithBookmarks(a, map[string]feed{rv: person}, false, map[string]bool{rv: !enabled})[rv]
	}

	for mode, policy := range map[string]string{
		"default-off": global + "false",
		"kind-off":    kind + root + "false" + global + "true",
		"kind-on":     global + "false" + kind + root + "true",
	} {
		t.Run(mode+"-resume", func(t *testing.T) {
			a := startRuntime(t, binary, "manager", manager+policy, true)
			a.discover(group, groupDiscovery, people)
			a.page("").ok(personList("start"))
			enabled := mode == "kind-on"
			stream := ordinary(a, "start", enabled)
			// A server can send an unsolicited bookmark. It advances the
			// resume cursor without producing any reconciliation.
			stream.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"resourceVersion": "mark+/="}})
			close(stream.done)
			resumed := ordinary(a, "mark+/=", enabled)
			resumed.sendEvent("ERROR", exchange{}.reject(410).response)
			close(resumed.done)
			a.page("").ok(personList("new"))
			fresh := ordinary(a, "new", enabled)
			p := personObject("kai", "9", object{"message": "ok"}, nil)
			fresh.sendEvent("ADDED", p)
			a.patch("kai", "9", object{key: "ok"}).ok(p)
			stopManager(a, syscall.SIGTERM, fresh)
		})
	}

	t.Run("selected-root-and-metadata-secondary", func(t *testing.T) {
		const flags = ns + root + "qa,true" + ns + config + "dev,false" +
			kind + config + "true" + global + "false" + mapConfigs + " --metadata-only=dev-sync,v1,ConfigMap"
		a := startRuntime(t, binary, "manager", selected+flags, false)
		a.discover(group, groupDiscovery, people)
		a.discover(core, coreDiscovery, people)
		const qaConfigs = core + "/namespaces/qa/configmaps"
		a.page("").ok(personList("dev"))
		a.expect("GET", qaPeople, namespaceQuery(person)).ok(personList("qa"))
		for _, path := range []string{configsPath, qaConfigs} {
			expectAccept(t, a.expect("GET", path, nil), acceptPartialList).ok(partialList(path))
		}
		want := map[string]feed{"dev": person, "qa": {qaPeople, filter, ""}, configsPath: {configsPath, "", ""}, qaConfigs: {qaConfigs, "", ""}}
		w := namespaceStreamsWithBookmarks(a, want, false, map[string]bool{"dev": true, configsPath: true})
		expectAccept(t, w[configsPath], acceptPartial)
		expectAccept(t, w[qaConfigs], acceptPartial)
		stopNamespaceStreams(a, w)
	})
	t.Run("wildcard-splits-independent-of-selector-and-transform", func(t *testing.T) {
		const flags = global + "true" + kind + root + "false" +
			ns + root + "dev,true" + ns + root + "*,true" +
			" --namespace-transform=" + root + "qa,retain --namespace-label-selector=" + root + "prod,team=red"
		a := startRuntime(t, binary, "manager", all+flags, false)
		a.discover(group, groupDiscovery, allPeople)
		want := map[string]feed{
			"dev": person, "qa": {qaPeople, filter, ""}, "prod": {prodPeople, filter + ",team=red", ""},
			"rest": {allPeople, filter, "metadata.namespace!=dev,metadata.namespace!=prod,metadata.namespace!=qa"},
		}
		for _, name := range []string{"dev", "prod", "qa", "rest"} {
			f := want[name]
			a.expect("GET", f.path, namespaceQuery(f)).ok(personList(name))
		}
		w := namespaceStreamsWithBookmarks(a, want, false, map[string]bool{"prod": true, "qa": true})
		stopNamespaceStreams(a, w)
	})
	for mode, enabled := range map[string]bool{"same": true, "split": false} {
		t.Run("static-"+mode, func(t *testing.T) {
			flags := manager + " " + ownerController + kind + root + fmt.Sprint(enabled)
			a := startRuntime(t, binary, "manager", flags, false)
			for range 2 {
				a.discover(group, groupDiscovery, people)
			}
			a.page("").ok(personList("one"))
			want := map[string]feed{"one": person}
			if !enabled {
				a.page("").ok(personList("two"))
				want["two"] = person
			}
			w := namespaceStreamsWithBookmarks(a, want, false, map[string]bool{"one": !enabled})
			p := personObject("kai", "3", object{"message": "ok", "owner": "blue"}, object{ownerKey: "blue"})
			w["one"].sendEvent("ADDED", p)
			a.patch("kai", "3", object{key: "ok"}).ok(p)
			stopNamespaceStreams(a, w)
		})

		t.Run("dynamic-"+mode, func(t *testing.T) {
			const peer = " --controller=peer,apps/v1,Deployment,dev,message --watch-value=peer,v1,ConfigMap,spec.source.keys,data.value"
			flags := manager + watchValueFlag + peer + kind + "peer,v1,ConfigMap," + fmt.Sprint(enabled)
			a := startRuntime(t, binary, "manager", flags, false)
			a.discover(group, groupDiscovery, people)
			a.discover("/apis/apps/v1", appsDiscovery, people)
			b := *a
			b.root = deploymentPath
			a.page("").ok(personList("one"))
			b.page("").ok(ownedList("Deployment", "two"))
			w := a.scopedWatches(map[string]watchScope{"one": {people, true}, "two": {deploymentPath, true}})
			p := indexedPerson("kai", "1", "site")
			w["one"].sendEvent("ADDED", p)
			a.discover(core, coreDiscovery, people)
			a.expect("GET", configsPath, nil).ok(snapshot("first", dynamicConfig("site", "2", "base")).response)
			w["first"] = dynamicSynced(a, configsPath, "first", p)
			a.patch("kai", "1", object{key: "base"}).ok(p)
			d := indexedDeployment("peer", "3", "site")
			d["metadata"].(object)["labels"] = object{label: "true"}
			w["two"].sendEvent("ADDED", d)
			value := "base"
			if !enabled {
				value = "separate"
				a.discover(core, coreDiscovery, people)
				a.expect("GET", configsPath, nil).ok(snapshot("second", dynamicConfig("site", "4", value)).response)
				w["second"] = dynamicSyncedWithBookmarks(a, deploymentPath+"/peer", configsPath, "second", d, false)
			}
			b.patch("peer", "3", object{key: value}).ok(d)
			stopNamespaceStreams(a, w)
		})
	}

	// sendInitialEvents needs the initialization-end marker. Once the
	// first snapshot completes or falls back, apply the configured policy.
	for _, mode := range []string{"boundary", "fallback"} {
		t.Run("watch-list-"+mode, func(t *testing.T) {
			a := startRuntime(t, binary, "manager", manager+global+"false --watch-list", false)
			a.discover(group, groupDiscovery, people)
			initial := namespaceStreams(a, map[string]feed{people: person}, true)[people]
			if mode == "fallback" {
				initial.sendEvent("ERROR", exchange{}.reject(410).response)
				close(initial.done)
				a.page("").ok(personList("sync"))
			} else {
				initial.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"resourceVersion": "sync", "annotations": object{"k8s.io/initial-events-end": "true"}}})
				close(initial.done)
			}
			stopManager(a, syscall.SIGTERM, ordinary(a, "sync", false))
		})
	}

	var rules strings.Builder
	for i := range 32 {
		fmt.Fprintf(&rules, " --namespace-transform=%sns%02d,retain", root, i)
	}
	const off = global + "false"
	const scope = ns + root + "dev,false"
	for name, opts := range map[string]string{
		"default-empty": manager + global, "default-text": manager + global + "False", "default-number": manager + global + "1",
		"default-duplicate": manager + off + global + "true", "default-unshared": devController + informerFlags + off,
		"default-no-watch": devController + off, "kind-unshared": devController + informerFlags + kind + root + "true",
		"unknown-controller": manager + kind + "other,lab.example/v1,Person,true",
		"unknown-kind":       manager + kind + config + "true", "kind-missing": manager + kind + root,
		"kind-bool": manager + kind + root + "TRUE", "kind-duplicate": manager + kind + root + "false" + kind + root + "true",
		"kind-extra": manager + kind + root + "true,extra", "namespace-duplicate": all + scope + scope,
		"namespace-missing": all + ns + root + "dev", "namespace-bool": all + ns + root + "dev,0",
		"namespace-single": manager + scope, "namespace-unknown": selected + ns + root + "prod,true",
		"namespace-wildcard-selected": selected + ns + root + "*,true", "namespace-malformed": all + ns + root + "bad.ns,false",
		"namespace-dynamic": all + watchValueFlag + ns + config + "dev,false", "namespace-limit": all + rules.String() + scope,
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", opts, false).finish(true) })
	}
}
