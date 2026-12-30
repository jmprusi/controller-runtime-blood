package conformance

import (
	"fmt"
	"net/url"
	"strings"
	"syscall"
	"testing"
)

func TestWildcardNamespaceSelectors(t *testing.T) {
	binary := clientBinary(t)
	const (
		manager      = allController + sharedFlags
		discovery    = "/apis/lab.example/v1"
		qaPeople     = discovery + "/namespaces/qa/people"
		root         = "dev-sync,lab.example/v1,Person,"
		config       = "dev-sync,v1,ConfigMap,"
		labels       = " --namespace-label-selector="
		fields       = " --namespace-field-selector="
		genericLabel = " --watch-label-selector="
		genericField = " --watch-field-selector="
		enabled      = label + "=true"
		devOnly      = labels + root + "dev,stage=local"
		exclude      = "metadata.namespace!=dev"
	)
	type feed = namespaceFeed
	dev := feed{people, enabled + ",stage=local", ""}
	other := feed{allPeople, enabled, exclude}
	start := func(t *testing.T, args string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", manager+args, false)
		a.discover(discovery, groupDiscovery, allPeople)
		return a
	}
	page := func(a *reconcileAPI, f feed) request {
		a.t.Helper()
		return a.expect("GET", f.path, namespaceQuery(f))
	}
	p := func(ns, rv string) object { return inNamespace(ns, indexedPerson("kai", rv, "site")) }
	t.Run("sorted-and-paged-fallback", func(t *testing.T) {
		const flags = genericLabel + root + "tier=default" + genericField + root + "metadata.name!=old" +
			fields + root + "qa,metadata.name=kai" + devOnly + labels + root + "*,tier=rest"
		a := start(t, flags+" --list-page-size=1")
		want := map[string]feed{
			"d":   {people, enabled + ",stage=local", "metadata.name!=old"},
			"q":   {qaPeople, enabled + ",tier=default", "metadata.name=kai"},
			"all": {allPeople, enabled + ",tier=rest", exclude + ",metadata.namespace!=qa,metadata.name!=old"},
		}
		list := func(id, cursor string) request {
			t.Helper()
			f := want[id]
			q := namespaceQuery(f)
			q.Set("limit", "1")
			if cursor != "" {
				q.Set("continue", cursor)
			}
			return a.expect("GET", f.path, q)
		}
		list("d", "").ok(personList("d"))
		list("q", "").ok(personList("q"))
		first := personList("all", p("prod", "9"))
		first["metadata"].(object)["continue"] = "opaque+/="
		list("all", "").ok(first)
		list("all", "opaque+/=").ok(personList("all"))
		w := namespaceStreams(a, want, false)
		for _, test := range []struct{ id, ns string }{{"d", "dev"}, {"q", "qa"}, {"all", "prod"}} {
			item := p(test.ns, "11")
			item["spec"].(object)["message"] = test.ns
			w[test.id].sendEvent("MODIFIED", item)
			scopedPeople(a, test.ns).patch("kai", "11", object{key: test.ns}).ok(item)
		}
		w["all"].sendEvent("ERROR", exchange{}.reject(410).response)
		close(w["all"].done)
		list("all", "").ok(personList("fresh"))
		w["all"] = namespaceStreams(a, map[string]feed{"fresh": want["all"]}, false)["fresh"]
		stopNamespaceStreams(a, w)
	})
	t.Run("fallback-only", func(t *testing.T) {
		a := start(t, genericField+root+"metadata.name!=old"+fields+root+"*,metadata.name=kai")
		f := feed{allPeople, enabled, "metadata.name=kai"}
		page(a, f).ok(personList("all"))
		w := namespaceStreams(a, map[string]feed{"all": f}, false)
		stopNamespaceStreams(a, w)
	})
	t.Run("cache-isolation-and-expiry", func(t *testing.T) {
		const value = " --cache-value=dev-sync,v1,ConfigMap,spec.binding.keys,data.value"
		a := start(t, value+devOnly+fields+config+"dev,metadata.name=site")
		a.discover("/api/v1", coreDiscovery, allPeople)
		page(a, dev).ok(personList("dev"))
		page(a, other).ok(personList("other"))
		local := feed{configsPath, "", "metadata.name=site"}
		global := feed{allConfigs, "", exclude}
		page(a, local).ok(snapshot("local", dynamicConfig("site", "2", "local-value")).response)
		page(a, global).ok(snapshot("global", inNamespace("prod", dynamicConfig("site", "3", "global-value"))).response)
		w := namespaceStreams(a, map[string]feed{"dev": dev, "other": other, "local": local, "global": global}, false)
		reconcile := func(ns, rv, value string) {
			t.Helper()
			b := scopedPeople(a, ns)
			item := p(ns, rv)
			b.get("kai").ok(item)
			b.patch("kai", rv, object{key: value}).ok(item)
		}
		w["dev"].sendEvent("ADDED", p("dev", "4"))
		reconcile("dev", "4", "local-value")
		w["other"].sendEvent("ADDED", p("prod", "5"))
		reconcile("prod", "5", "global-value")
		// Expiring the wildcard snapshot may only retire fallback rows.
		w["other"].sendEvent("ERROR", exchange{}.reject(410).response)
		close(w["other"].done)
		page(a, other).ok(personList("fresh"))
		w["other"] = namespaceStreams(a, map[string]feed{"fresh": other}, false)["fresh"]
		w["global"].sendEvent("MODIFIED", inNamespace("prod", dynamicConfig("site", "6", "no-root")))
		close(w["global"].done)
		w["global"] = namespaceStreams(a, map[string]feed{"6": global}, false)["6"]
		w["local"].sendEvent("MODIFIED", dynamicConfig("site", "7", "updated"))
		reconcile("dev", "8", "updated")
		stopNamespaceStreams(a, w)
	})
	t.Run("metadata-map-watch-list", func(t *testing.T) {
		const flags = " --map=dev-sync,v1,ConfigMap,metadata.name,spec.binding.keys --metadata-only=dev-sync,v1,ConfigMap --watch-list" +
			labels + config + "dev,owner=dev" + fields + config + "*,metadata.name=site"
		a := start(t, flags)
		a.discover("/api/v1", coreDiscovery, allPeople)
		want := map[string]feed{
			allPeople:   {allPeople, enabled, ""},
			configsPath: {configsPath, "owner=dev", ""},
			allConfigs:  {allConfigs, "", exclude + ",metadata.name=site"},
		}
		w := namespaceStreams(a, want, true)
		expectAccept(t, w[allPeople], "application/json")
		for _, ns := range []string{"dev", "prod"} {
			w[allPeople].sendEvent("ADDED", p(ns, "1"))
		}
		for path, s := range w {
			version, kind := personVersion, "Person"
			if path != allPeople {
				version, kind = metaVersion, partialKind
				expectAccept(t, s, acceptPartial)
			}
			s.sendEvent("BOOKMARK", object{"apiVersion": version, "kind": kind, "metadata": object{"resourceVersion": "2", "annotations": object{"k8s.io/initial-events-end": "true"}}})
		}
		for _, row := range []struct{ path, ns string }{{configsPath, "dev"}, {allConfigs, "prod"}} {
			w[row.path].sendEvent("ADDED", partialObject(inNamespace(row.ns, indexedConfig("site", "3"))))
			scopedPeople(a, row.ns).get("kai").ok(p(row.ns, "4"))
		}
		stopNamespaceStreams(a, w)
	})
	t.Run("owned-secondary", func(t *testing.T) {
		a := start(t, " "+ownsDeployment+labels+"dev-sync,apps/v1,Deployment,dev,tier=dev")
		a.discover("/apis/apps/v1", appsDiscovery, allPeople)
		a.page("").ok(personList("roots", p("dev", "1"), p("prod", "1")))
		local := feed{deploymentPath, "tier=dev", ""}
		global := feed{allDeployments, "", exclude}
		page(a, local).ok(ownedList("Deployment", "local"))
		page(a, global).ok(ownedList("Deployment", "global"))
		w := namespaceStreams(a, map[string]feed{"roots": {allPeople, enabled, ""}, "local": local, "global": global}, false)
		for id, ns := range map[string]string{"local": "dev", "global": "prod"} {
			w[id].sendEvent("ADDED", inNamespace(ns, ownedItem("Deployment", "app", "2", controllerRef(p(ns, "1")))))
			scopedPeople(a, ns).get("kai").ok(p(ns, "3"))
		}
		stopNamespaceStreams(a, w)
	})
	for mode, selector := range map[string]string{"share": "stage=local", "split": "stage=another"} {
		t.Run("selected-"+mode, func(t *testing.T) {
			const peer = " --controller=peer,lab.example/v1,Person,dev+qa,owner"
			a := start(t, devOnly+peer+genericLabel+"peer,lab.example/v1,Person,"+selector)
			a.discover(discovery, groupDiscovery, allPeople)
			page(a, dev).ok(personList("dev"))
			page(a, other).ok(personList("other"))
			qa := feed{qaPeople, enabled + "," + selector, ""}
			want := map[string]feed{"dev": dev, "other": other, "qa": qa}
			id := "dev"
			if mode == "split" {
				id = "peer"
				want[id] = feed{people, qa.labels, ""}
				page(a, want[id]).ok(personList(id))
			}
			page(a, qa).ok(personList("qa"))
			w := namespaceStreams(a, want, false)
			item := p("dev", "5")
			item["spec"].(object)["owner"] = "team"
			w[id].sendEvent("ADDED", item)
			scopedPeople(a, "dev").patch("kai", "5", object{ownerKey: "team"}).ok(item)
			stopNamespaceStreams(a, w)
		})
	}
	// An API that ignores the field selector must not smuggle a namespace
	// already assigned to a concrete stream into the fallback store.
	for _, mode := range []string{"list", "watch", "delete", "watch-list", "relist", "concrete"} {
		t.Run("out-of-scope-"+mode, func(t *testing.T) {
			flags := devOnly
			if mode == "watch-list" {
				flags += " --watch-list"
			}
			a := start(t, flags)
			bad := inNamespace("dev", repairTarget("dev"))
			if mode == "watch-list" {
				w := namespaceStreams(a, map[string]feed{people: dev, allPeople: other}, true)
				w[allPeople].sendEvent("ADDED", bad)
				close(w[allPeople].done)
				a.finish(true)
				disconnected(t, w[people])
				return
			}
			if mode == "concrete" {
				page(a, dev).ok(personList("dev", inNamespace("prod", repairTarget("prod"))))
				a.finish(true)
				return
			}
			page(a, dev).ok(personList("dev"))
			if mode == "list" {
				page(a, other).ok(personList("other", bad))
				a.finish(true)
				return
			}
			page(a, other).ok(personList("other"))
			w := namespaceStreams(a, map[string]feed{"dev": dev, "other": other}, false)
			if mode == "relist" {
				w["other"].sendEvent("ERROR", exchange{}.reject(410).response)
				close(w["other"].done)
				page(a, other).ok(personList("new", bad))
			} else {
				kind := "ADDED"
				if mode == "delete" {
					kind = "DELETED"
				}
				w["other"].sendEvent(kind, bad)
				close(w["other"].done)
			}
			a.finish(true)
			disconnected(t, w["dev"])
		})
	}
	t.Run("out-of-scope-projected-secondary", func(t *testing.T) {
		a := start(t, mapConfigs+" --metadata-only=dev-sync,v1,ConfigMap"+labels+config+"dev,tier=dev")
		a.discover("/api/v1", coreDiscovery, allPeople)
		a.page("").ok(personList("roots"))
		expectAccept(t, page(a, feed{configsPath, "tier=dev", ""}), acceptPartialList).ok(partialList("dev"))
		expectAccept(t, page(a, feed{allConfigs, "", exclude}), acceptPartialList).ok(partialList("other", partialObject(indexedConfig("site", "12"))))
		a.finish(true)
	})
	var options, excluded []string
	for i := range 32 {
		ns := fmt.Sprintf("ns%02d", i)
		options = append(options, labels+root+ns+",x=y")
		excluded = append(excluded, "metadata.namespace!="+ns)
	}
	maximum := strings.Join(options, "")
	t.Run("limit", func(t *testing.T) {
		a := start(t, maximum+labels+root+"*,x=fallback"+fields+root+"ns00,metadata.name=kai")
		for i := range 32 {
			q := url.Values{"labelSelector": {enabled + ",x=y"}}
			if i == 0 {
				q.Set("fieldSelector", "metadata.name=kai")
			}
			a.expect("GET", fmt.Sprintf("%s/namespaces/ns%02d/people", discovery, i), q).ok(personList(fmt.Sprint(i)))
		}
		last := page(a, feed{allPeople, enabled + ",x=fallback", strings.Join(excluded, ",")})
		stopManager(a, syscall.SIGTERM, last)
	})
	for mode, args := range map[string]string{
		"too-many": manager + maximum + devOnly, "duplicate": manager + devOnly + labels + root + "dev,x=y",
		"duplicate-fallback": manager + fields + root + "*,x=y" + fields + root + "*,z=w",
		"empty":              manager + labels + root + ",x=y", "cluster": manager + labels + root + "-,x=y",
		"nested-selection": manager + labels + root + "dev+qa,x=y", "malformed": manager + labels + root + "bad.ns,x=y",
		"unknown": manager + labels + "unknown,lab.example/v1,Person,dev,x=y",
		"dynamic": manager + watchValueFlag + labels + config + "dev,x=y", "unused": manager + fields + config + "*,metadata.name=x",
		"no-shared": allController + informerFlags + devOnly, "no-watch": allController + " --cache" + devOnly,
		"no-cache": allController + " --watch" + devOnly,
	} {
		t.Run("invalid-"+mode, func(t *testing.T) {
			startRuntime(t, binary, "manager", args, false).finish(true)
		})
	}
}
