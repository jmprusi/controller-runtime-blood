package conformance

import (
	"fmt"
	"strings"
	"syscall"
	"testing"
)

// The transform is one cache.Config field. A namespace-specific transform
// replaces the kind's entire transform, independently of both selectors.
func TestManagerNamespaceTransforms(t *testing.T) {
	binary := clientBinary(t)
	const (
		manager   = allController + sharedFlags
		selected  = "--controller=dev-sync,lab.example/v1,Person,dev+qa,message" + sharedFlags
		group     = "/apis/lab.example/v1"
		core      = "/api/v1"
		apps      = "/apis/apps/v1"
		qaPeople  = group + "/namespaces/qa/people"
		qaConfigs = core + "/namespaces/qa/configmaps"
		enabled   = label + "=true"
		root      = "dev-sync,lab.example/v1,Person"
		cm        = "dev-sync,v1,ConfigMap"
		deploy    = "dev-sync,apps/v1,Deployment"
		global    = " --default-strip-managed-fields"
		retain    = " --retain-managed-fields="
		ns        = " --namespace-transform="
		strip     = " --strip-managed-fields="
		status    = " --strip-status="
		metadata  = " --metadata-only="
		managers  = "metadata.managedFields[*].manager"
		cached    = " --cache-value=" + cm + ",spec.binding.keys," + managers
		dynamic   = " --watch-value=" + cm + ",spec.binding.keys," + managers
	)
	type feed = namespaceFeed
	list := func(a *reconcileAPI, f feed) request {
		a.t.Helper()
		return a.expect("GET", f.path, namespaceQuery(f))
	}
	managed := func(o object, name string) object {
		o["metadata"].(object)["managedFields"] = []object{{
			"manager": name, "operation": "Update", "apiVersion": o["apiVersion"],
			"fieldsType": "FieldsV1", "fieldsV1": object{"f:metadata": object{"f:labels": object{}}},
		}}
		return o
	}
	person := func(scope, rv string) object {
		return inNamespace(scope, indexedPerson("kai", rv, "site"))
	}
	repair := func(a *reconcileAPI, p object, value string) {
		a.t.Helper()
		var annotations any
		if value != "" {
			annotations = object{key: value}
		}
		a.patch("kai", p["metadata"].(object)["resourceVersion"].(string), annotations).ok(p)
	}
	for _, field := range []string{"status.phase", managers} {
		t.Run("wildcard-"+field, func(t *testing.T) {
			// A transform alone splits dev. A selector alone splits test,
			// which inherits the kind's status transform over the global.
			const flags = ns + deploy + ",qa,strip-status" + ns + deploy + ",*,strip-both" +
				ns + deploy + ",prod,strip-managed-fields" + ns + deploy + ",dev,retain" +
				" --namespace-label-selector=" + deploy + ",prod,tier=prod" +
				" --namespace-field-selector=" + deploy + ",test,metadata.name!=old" +
				" --watch-label-selector=" + deploy + ",tier=base" +
				" --watch-field-selector=" + deploy + ",metadata.name=site"
			a := startRuntime(t, binary, "manager", manager+flags+status+deploy+global+" --cache-value="+deploy+",spec.binding.keys,"+field, true)
			a.discover(group, groupDiscovery, allPeople)
			a.discover(apps, appsDiscovery, allPeople)
			a.page("").ok(personList("roots"))
			want := map[string]feed{"roots": {allPeople, enabled, ""}}
			type policy struct {
				scope                   string
				f                       feed
				keepStatus, keepManaged bool
			}
			const base = "tier=base"
			const byName = "metadata.name=site"
			const exclude = "metadata.namespace!=dev,metadata.namespace!=prod,metadata.namespace!=qa,metadata.namespace!=test,"
			policies := []policy{
				{"dev", feed{deploymentPath, base, byName}, true, true},
				{"prod", feed{apps + "/namespaces/prod/deployments", "tier=prod", byName}, true, false},
				{"qa", feed{apps + "/namespaces/qa/deployments", base, byName}, false, true},
				{"test", feed{apps + "/namespaces/test/deployments", base, "metadata.name!=old"}, false, true},
				{"rest", feed{allDeployments, base, exclude + byName}, false, false},
			}
			item := func(scope, rv string) object {
				o := inNamespace(scope, indexedDeployment("site", rv, "binding"))
				o["status"] = object{"phase": "status-" + scope + "-" + rv}
				tier := "base"
				if scope == "prod" {
					tier = "prod"
				}
				o["metadata"].(object)["labels"] = object{"tier": tier}
				return managed(o, "manager-"+scope+"-"+rv)
			}
			for _, p := range policies {
				want[p.scope] = p.f
				expectAccept(t, list(a, p.f), "application/json").ok(ownedList("Deployment", p.scope, item(p.scope, "1")))
			}
			w := namespaceStreams(a, want, false)
			for _, p := range policies {
				b := scopedPeople(a, p.scope)
				check := func(rv, child string) {
					t.Helper()
					live := person(p.scope, rv)
					b.get("kai").ok(live)
					value := ""
					if field == managers && p.keepManaged {
						value = "manager-" + p.scope + "-" + child
					}
					if field == "status.phase" && p.keepStatus {
						value = "status-" + p.scope + "-" + child
					}
					repair(b, live, value)
				}
				w["roots"].sendEvent("ADDED", person(p.scope, "2"))
				check("2", "1")
				w[p.scope].sendEvent("MODIFIED", item(p.scope, "3"))
				check("4", "3")
			}
			stopNamespaceStreams(a, w)
		})
	}

	for name, policy := range map[string]string{
		"inherited-strip": ns + cm + ",dev,retain",
		"explicit-retain": ns + cm + ",qa,strip-managed-fields" + retain + cm,
	} {
		t.Run("selected-metadata-watch-list-and-expiry-"+name, func(t *testing.T) {
			flags := selected + cached + metadata + cm + global + policy + " --watch-list"
			a := startRuntime(t, binary, "manager", flags, true)
			a.discover(group, groupDiscovery, people)
			a.discover(core, coreDiscovery, people)
			want := map[string]feed{
				people: {people, enabled, ""}, qaPeople: {qaPeople, enabled, ""},
				configsPath: {configsPath, "", ""}, qaConfigs: {qaConfigs, "", ""},
			}
			w := namespaceStreams(a, want, true)
			item := func(scope, rv string) object {
				return managed(inNamespace(scope, indexedConfig("site", rv)), "manager-"+scope+"-"+rv)
			}
			for path, s := range w {
				v, k := personVersion, "Person"
				if path == configsPath || path == qaConfigs {
					scope := "dev"
					if path == qaConfigs {
						scope = "qa"
					}
					expectAccept(t, s, acceptPartial)
					s.sendEvent("ADDED", partialObject(item(scope, "1")))
					v, k = metaVersion, partialKind
				}
				s.sendEvent("BOOKMARK", object{"apiVersion": v, "kind": k, "metadata": object{"resourceVersion": "2", "annotations": object{"k8s.io/initial-events-end": "true"}}})
			}
			for _, row := range []struct{ scope, root, child string }{{"dev", people, configsPath}, {"qa", qaPeople, qaConfigs}} {
				b := scopedPeople(a, row.scope)
				check := func(rv, child string, read bool) {
					t.Helper()
					live := person(row.scope, rv)
					if read {
						b.get("kai").ok(live)
					}
					value := ""
					if row.scope == "dev" {
						value = "manager-dev-" + child
					}
					repair(b, live, value)
				}
				w[row.root].sendEvent("ADDED", person(row.scope, "3"))
				check("3", "1", true)
				// Watch may fall back to a full item. The cache policy remains
				// the same through the following 410 and projected relist.
				w[row.child].sendEvent("MODIFIED", item(row.scope, "4"))
				check("5", "4", true)
				w[row.child].sendEvent("ERROR", exchange{}.reject(410).response)
				close(w[row.child].done)
				expectAccept(t, a.expect("GET", row.child, watchListQuery("", "4")), acceptPartial).reject(422)
				expectAccept(t, list(a, want[row.child]), acceptPartialList).ok(partialList("6", partialObject(item(row.scope, "6"))))
				w[row.child] = expectAccept(t, dynamicSyncedAt(a, row.root+"/kai", row.child, "6", person(row.scope, "7")), acceptPartial)
				check("7", "6", false)
			}
			stopNamespaceStreams(a, w)
		})

	}
	t.Run("root-index-and-live-read", func(t *testing.T) {
		const count = " --cache-count=" + cm + ",metadata.name," + managers
		flags := manager + global + count + ns + root + ",dev,retain " + ownsDeployment
		a := startRuntime(t, binary, "manager", flags, false)
		a.discover(group, groupDiscovery, allPeople)
		a.discover(apps, appsDiscovery, allPeople)
		a.discover(core, coreDiscovery, allPeople)
		want := map[string]feed{
			"dev": {people, enabled, ""}, "other": {allPeople, enabled, "metadata.namespace!=dev"},
			"apps": {allDeployments, "", ""}, "items": {allConfigs, "", ""},
		}
		list(a, want["dev"]).ok(personList("dev"))
		list(a, want["other"]).ok(personList("other"))
		list(a, want["apps"]).ok(ownedList("Deployment", "apps"))
		list(a, want["items"]).ok(snapshot("items", inNamespace("dev", indexedConfig("site", "1")), inNamespace("qa", indexedConfig("site", "1"))).response)
		w := namespaceStreams(a, want, false)
		for _, row := range []struct{ scope, id string }{{"dev", "dev"}, {"qa", "other"}} {
			b := scopedPeople(a, row.scope)
			p := managed(person(row.scope, "2"), "site")
			w[row.id].sendEvent("ADDED", p)
			if row.scope == "dev" {
				b.get("kai").ok(p)
				repair(b, p, "1")
			} else {
				// No cached index match remains after the global transform.
				repair(b, p, "0")
			}
			w["apps"].sendEvent("ADDED", inNamespace(row.scope, ownedItem("Deployment", "app", "3", controllerRef(p))))
			live := managed(person(row.scope, "4"), "site")
			b.get("kai").ok(live)
			repair(b, live, "1")
		}
		stopNamespaceStreams(a, w)
	})

	for mode, opts := range map[string]string{
		"default": global, "retain": retain + cm + global, "whole-status-transform": global + status + cm,
		"both": strip + cm + status + cm + global, "cluster-default": global,
	} {
		t.Run("dynamic-"+mode, func(t *testing.T) {
			path, policy := configsPath, dynamic
			obj := indexedConfig("site", "1")
			if mode == "cluster-default" {
				path = namespaces
				policy = " --watch-cluster-value=dev-sync,v1,Namespace,spec.binding.keys," + managers
				obj = object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": "site", "uid": "ns-site", "resourceVersion": "1"}}
			}
			a, root := startDynamic(t, binary, opts+policy)
			p := indexedPerson("kai", "2", "site")
			root.sendEvent("ADDED", p)
			a.discover(core, coreDiscovery, people)
			page := snapshot("items", managed(obj, "dynamic")).response
			if path == namespaces {
				page["kind"] = "NamespaceList"
			}
			a.expect("GET", path, nil).ok(page)
			stream := dynamicSynced(a, path, "items", p)
			value := ""
			if mode == "retain" || mode == "whole-status-transform" {
				value = "dynamic"
			}
			repair(a, p, value)
			stopManager(a, syscall.SIGTERM, root, stream)
		})
	}

	for _, mode := range []string{"same", "split"} {
		t.Run("shared-effective-"+mode, func(t *testing.T) {
			const peer = " --controller=peer,apps/v1,Deployment,dev,message --cache-value=peer,v1,ConfigMap,spec.source.keys," + managers
			args := manager + global + cached + ns + cm + ",dev,retain" + peer
			if mode == "same" {
				args += retain + "peer,v1,ConfigMap"
			}
			a := startRuntime(t, binary, "manager", args, false)
			a.discover(group, groupDiscovery, allPeople)
			a.discover(core, coreDiscovery, allPeople)
			a.discover(apps, appsDiscovery, allPeople)
			a.discover(core, coreDiscovery, allPeople)
			want := map[string]feed{
				"all": {allPeople, enabled, ""}, "local": {configsPath, "", ""},
				"other": {allConfigs, "", "metadata.namespace!=dev"}, "peer": {deploymentPath, enabled, ""},
			}
			item := managed(inNamespace("dev", indexedConfig("site", "1")), "writer")
			list(a, want["all"]).ok(personList("all"))
			list(a, want["local"]).ok(snapshot("local", item).response)
			list(a, want["other"]).ok(snapshot("other").response)
			list(a, want["peer"]).ok(ownedList("Deployment", "peer"))
			if mode == "split" {
				want["stripped"] = want["local"]
				list(a, want["stripped"]).ok(snapshot("stripped", item).response)
			}
			w := namespaceStreams(a, want, false)
			p := person("dev", "2")
			w["all"].sendEvent("ADDED", p)
			local := scopedPeople(a, "dev")
			local.get("kai").ok(p)
			repair(local, p, "writer")
			other := *a
			other.root = deploymentPath
			d := indexedDeployment("peer", "3", "site")
			d["metadata"].(object)["labels"] = object{label: "true"}
			d["metadata"].(object)["annotations"] = object{key: "current"}
			w["peer"].sendEvent("ADDED", d)
			other.get("peer").ok(d)
			var expected any
			if mode == "same" {
				expected = object{key: "writer"}
			}
			other.patch("peer", "3", expected).ok(d)
			stopNamespaceStreams(a, w)
		})
	}

	t.Run("dynamic-equivalent-kind-and-default", func(t *testing.T) {
		const other = " --controller=peer,apps/v1,Deployment,dev,message --watch-value=peer,v1,ConfigMap,spec.source.keys," + managers
		args := devController + sharedFlags + dynamic + other + global + strip + "peer,v1,ConfigMap"
		a := startRuntime(t, binary, "manager", args, false)
		a.discover(group, groupDiscovery, people)
		a.discover(apps, appsDiscovery, people)
		peer := *a
		peer.root = deploymentPath
		a.page("").ok(personList("one"))
		peer.page("").ok(ownedList("Deployment", "two"))
		w := a.scopedWatches(map[string]watchScope{"one": {people, true}, "two": {deploymentPath, true}})
		p := indexedPerson("kai", "1", "site")
		w["one"].sendEvent("ADDED", p)
		a.discover(core, coreDiscovery, people)
		a.expect("GET", configsPath, nil).ok(snapshot("items", managed(indexedConfig("site", "2"), "writer")).response)
		stream := dynamicSynced(a, configsPath, "items", p)
		repair(a, p, "")
		// The second registration must see the already-synced projection
		// without another ConfigMap LIST or a live root GET.
		d := indexedDeployment("peer", "3", "site")
		d["metadata"].(object)["labels"] = object{label: "true"}
		d["metadata"].(object)["annotations"] = object{key: "current"}
		w["two"].sendEvent("ADDED", d)
		peer.patch("peer", "3", nil).ok(d)
		stopManager(a, syscall.SIGTERM, w["one"], w["two"], stream)
	})

	var rules strings.Builder
	for i := range 32 {
		fmt.Fprintf(&rules, " --namespace-label-selector=%s,ns%02d,x=y", root, i)
	}
	t.Run("combined-limit", func(t *testing.T) {
		// Additional options on an existing scope and '*' do not take
		// extra slots in the concrete wildcard split.
		args := manager + rules.String() + ns + root + ",ns01,strip-status" + ns + root + ",*,retain"
		a := startRuntime(t, binary, "manager", args, false)
		a.discover(group, groupDiscovery, allPeople)
		var excluded []string
		for i := range 32 {
			scope := fmt.Sprintf("ns%02d", i)
			f := feed{group + "/namespaces/" + scope + "/people", enabled + ",x=y", ""}
			list(a, f).ok(personList(scope))
			excluded = append(excluded, "metadata.namespace!="+scope)
		}
		last := list(a, feed{allPeople, enabled, strings.Join(excluded, ",")})
		stopManager(a, syscall.SIGTERM, last)
	})
	const dev = ns + root + ",dev,retain"
	for mode, opts := range map[string]string{
		"duplicate-default":     manager + global + global,
		"assigned-default":      manager + global + "=true",
		"default-no-watch":      allController + global,
		"default-no-share":      allController + informerFlags + global,
		"retain-no-share":       allController + informerFlags + retain + root,
		"retain-unknown":        manager + retain + "other,v1,ConfigMap",
		"retain-unused":         manager + retain + cm,
		"retain-duplicate":      manager + retain + root + retain + root,
		"retain-strip":          manager + retain + root + strip + root,
		"status-retain":         manager + status + root + retain + root,
		"retain-dynamic-status": manager + dynamic + retain + cm + status + cm,
		"dynamic-source":        manager + dynamic + ns + cm + ",dev,retain",
		"unused":                manager + ns + cm + ",dev,retain",
		"unknown":               manager + ns + "other,v1,ConfigMap,dev,retain",
		"missing-mode":          manager + ns + root + ",dev",
		"unknown-mode":          manager + ns + root + ",dev,identity",
		"extra":                 manager + dev + ",extra",
		"duplicate":             manager + dev + ns + root + ",dev,strip-status",
		"outside":               selected + ns + root + ",prod,retain",
		"fallback-on-selected":  selected + ns + root + ",*,retain",
		"singleton":             devController + sharedFlags + dev,
		"cluster":               clusterController + sharedFlags + ns + "cluster-sync,v1,Namespace,dev,retain",
		"malformed":             manager + ns + root + ",bad.ns,retain",
		"unshared":              allController + informerFlags + dev,
		"partial-status":        selected + cached + metadata + cm + ns + cm + ",qa,strip-status",
		"partial-both":          manager + cached + ns + cm + ",*,strip-both" + metadata + cm,
		"combined-limit":        manager + rules.String() + dev,
	} {
		t.Run("invalid-"+mode, func(t *testing.T) {
			startRuntime(t, binary, "manager", opts, false).finish(true)
		})
	}
}
