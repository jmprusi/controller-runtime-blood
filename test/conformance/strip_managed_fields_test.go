package conformance

import (
	"encoding/json"
	"syscall"
	"testing"
)

func TestManagerStripManagedFields(t *testing.T) {
	binary := clientBinary(t)
	const (
		manager         = devController + sharedFlags
		discovery       = "/apis/lab.example/v1"
		strip           = " --strip-managed-fields=dev-sync,v1,ConfigMap"
		projection      = " --metadata-only=dev-sync,v1,ConfigMap"
		stripRoot       = " --strip-managed-fields=dev-sync,lab.example/v1,Person"
		stripDeployment = " --strip-managed-fields=dev-sync,apps/v1,Deployment"
		managers        = "metadata.managedFields[*].manager"
		ordinary        = "application/json"
	)
	managed := func(o object, name string) object {
		m := o["metadata"].(object)
		m["managedFields"] = []object{{"manager": name, "operation": "Update", "apiVersion": o["apiVersion"], "fieldsType": "FieldsV1", "fieldsV1": object{"f:metadata": object{"f:labels": object{}}}}}
		m["generation"] = json.Number("9007199254740993")
		return o
	}
	config := func(rv, name string) object { return managed(indexedConfig("site", rv), name) }
	for _, mode := range []string{"cache", "watch"} {
		for _, representation := range []string{"full", "partial"} {
			for transform, flag := range map[string]string{"strip": strip, "retain": ""} {
				t.Run(mode+"-"+representation+"-"+transform, func(t *testing.T) {
					flags := manager + " --" + mode + "-value=dev-sync,v1,ConfigMap,spec.binding.keys," + managers + flag
					listAccept, watchAccept := ordinary, ordinary
					if representation == "partial" {
						flags += projection
						listAccept, watchAccept = acceptPartialList, acceptPartial
					}
					a := startRuntime(t, binary, "manager", flags, true)
					a.discover(discovery, groupDiscovery, people)
					if mode == "cache" {
						a.discover("/api/v1", coreDiscovery, people)
					}
					expectAccept(t, a.page(""), ordinary).ok(personList("roots"))
					p := indexedPerson("kai", "1", "site")
					var root, stream request
					if mode == "watch" {
						root = a.watch("roots")
						root.sendEvent("ADDED", p)
						a.discover("/api/v1", coreDiscovery, people)
					}
					page := func(rv, name string) {
						t.Helper()
						c := config(rv, name)
						body := snapshot(rv, c).response
						if representation == "partial" {
							body = partialList(rv, partialObject(c))
						}
						expectAccept(t, a.expect("GET", configsPath, nil), listAccept).ok(body)
					}
					repair := func(rv, name string) {
						t.Helper()
						var annotations any
						if flag == "" {
							annotations = object{key: name}
						}
						expectAccept(t, a.patch("kai", rv, annotations), ordinary).ok(p)
					}
					page("2", "first")
					if mode == "watch" {
						stream = dynamicSynced(a, configsPath, "2", p)
					} else {
						w := a.ownedRequests(map[string]string{people: "roots", configsPath: "2"})
						root, stream = w[people], w[configsPath]
						root.sendEvent("ADDED", p)
						expectAccept(t, a.get("kai"), ordinary).ok(p)
					}
					expectAccept(t, stream, watchAccept)
					repair("1", "first")
					// A full-object fallback to a metadata watch still passes through
					// the same cache transformation as the initial projected page.
					stream.sendEvent("MODIFIED", config("3", "second"))
					p = indexedPerson("kai", "4", "site")
					expectAccept(t, a.get("kai"), ordinary).ok(p)
					repair("4", "second")
					stream.sendEvent("ERROR", exchange{}.reject(410).response)
					close(stream.done)
					page("5", "third")
					p = indexedPerson("kai", "6", "site")
					next := expectAccept(t, dynamicSynced(a, configsPath, "5", p), watchAccept)
					repair("6", "third")
					stopManager(a, syscall.SIGTERM, root, next)
				})
			}
		}
	}
	for mode, flag := range map[string]string{"retain": "", "strip": strip} {
		t.Run("mapping-"+mode, func(t *testing.T) {
			a := startRuntime(t, binary, "manager", manager+flag+" --map=dev-sync,v1,ConfigMap,"+managers+",spec.binding.keys", false)
			a.discover(discovery, groupDiscovery, people)
			a.discover("/api/v1", coreDiscovery, people)
			p := indexedPerson("kai", "1", "example")
			a.page("").ok(personList("root", p))
			a.expect("GET", configsPath, nil).ok(snapshot("items").response)
			w := a.ownedRequests(map[string]string{people: "root", configsPath: "items"})
			w[configsPath].sendEvent("ADDED", config("2", "example"))
			if flag == "" {
				a.get("kai").ok(p)
			}
			close(w[configsPath].done)
			next := a.ownedRequests(map[string]string{configsPath: "2"})[configsPath]
			stopManager(a, syscall.SIGTERM, w[people], next)
		})
	}
	t.Run("root-snapshot-and-live-get", func(t *testing.T) {
		const count = " --cache-count=dev-sync,v1,ConfigMap,metadata.name," + managers
		a := startRuntime(t, binary, "manager", manager+count+" "+ownsDeployment+stripRoot+stripDeployment, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		a.page("").ok(personList("roots"))
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps"))
		a.expect("GET", configsPath, nil).ok(snapshot("items", config("1", "ignored")).response)
		w := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps", configsPath: "items"})
		p := managed(ownerRoot("kai"), "site")
		w[people].sendEvent("ADDED", p)
		a.patch("kai", "1", object{key: "0"}).ok(p)
		// Preserved owner references route the root to a fresh read, whose
		// managedFields are available to the policy outside the informer.
		d := managed(ownedItem("Deployment", "app", "2", controllerRef(p)), "writer")
		w[deploymentPath].sendEvent("ADDED", d)
		live := managed(indexedPerson("kai", "3", ""), "site")
		expectAccept(t, a.get("kai"), ordinary).ok(live)
		a.patch("kai", "3", object{key: "1"}).ok(live)
		stopManager(a, syscall.SIGTERM, w[people], w[deploymentPath], w[configsPath])
	})
	t.Run("preserve-other-fields", func(t *testing.T) {
		const count = ` --cache-count=dev-sync,v1,ConfigMap,data.managedFields,spec.binding.keys,team=blue,field:metadata.annotations["example.org/color"]=green`
		a := startRuntime(t, binary, "manager", manager+strip+count, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		a.page("").ok(personList("roots"))
		c := config("1", "example")
		c["metadata"].(object)["labels"] = object{"team": "blue"}
		c["metadata"].(object)["annotations"] = object{"example.org/color": "green"}
		c["data"] = object{"managedFields": "nested"}
		a.expect("GET", configsPath, nil).ok(snapshot("items", c).response)
		w := a.ownedRequests(map[string]string{people: "roots", configsPath: "items"})
		p := indexedPerson("kai", "2", "nested")
		w[people].sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.patch("kai", "2", object{key: "1"}).ok(p)
		stopManager(a, syscall.SIGTERM, w[people], w[configsPath])
	})
	t.Run("preserve-template", func(t *testing.T) {
		const value = " --cache-value=dev-sync,apps/v1,Deployment,spec.binding.keys,spec.template." + managers
		a := startRuntime(t, binary, "manager", manager+stripDeployment+value, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.page("").ok(personList("roots"))
		d := managed(indexedDeployment("app", "1", nil), "outer")
		d["spec"].(object)["template"] = object{"metadata": object{"managedFields": []object{{"manager": "inner"}}}}
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "items", d))
		w := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "items"})
		p := indexedPerson("kai", "2", "app")
		w[people].sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.patch("kai", "2", object{key: "inner"}).ok(p)
		stopManager(a, syscall.SIGTERM, w[people], w[deploymentPath])
	})
	// Both controllers watch exactly the same ConfigMaps. Only equal
	// transformations may share their list, watch cursor and cached fields.
	for _, mode := range []string{"cache", "watch"} {
		for _, sharing := range []string{"same", "mixed"} {
			t.Run(mode+"-"+sharing, func(t *testing.T) {
				const peer = " --controller=peer,apps/v1,Deployment,dev,message"
				option := " --" + mode + "-value="
				flags := manager + peer + strip + option + "dev-sync,v1,ConfigMap,spec.binding.keys," + managers + option + "peer,v1,ConfigMap,spec.source.keys," + managers
				if sharing == "same" {
					flags += " --strip-managed-fields=peer,v1,ConfigMap"
				}
				a := startRuntime(t, binary, "manager", flags, false)
				discover := func() { a.discover("/api/v1", coreDiscovery, people) }
				list := func(rv string) { a.expect("GET", configsPath, nil).ok(snapshot(rv, config("1", "example")).response) }
				a.discover(discovery, groupDiscovery, people)
				if mode == "cache" {
					discover()
				}
				a.discover("/apis/apps/v1", appsDiscovery, people)
				if mode == "cache" {
					discover()
				}
				b := *a
				a.root, b.root = people, deploymentPath
				a.page("").ok(personList("roots"))
				wants := map[string]watchScope{"roots": {people, true}, "peer": {deploymentPath, true}}
				if mode == "cache" {
					list("stripped")
					wants["stripped"] = watchScope{configsPath, false}
				}
				b.page("").ok(ownedList("Deployment", "peer"))
				if mode == "cache" && sharing == "mixed" {
					list("kept")
					wants["kept"] = watchScope{configsPath, false}
				}
				w := a.scopedWatches(wants)
				p := indexedPerson("kai", "2", "site")
				w["roots"].sendEvent("ADDED", p)
				if mode == "watch" {
					discover()
					list("stripped")
					w["stripped"] = dynamicSynced(a, configsPath, "stripped", p)
				} else {
					a.get("kai").ok(p)
				}
				a.patch("kai", "2", nil).ok(p)
				d := indexedDeployment("peer", "3", "site")
				d["metadata"].(object)["labels"] = object{label: "true"}
				d["metadata"].(object)["annotations"] = object{key: "current"}
				w["peer"].sendEvent("ADDED", d)
				if mode == "cache" {
					b.get("peer").ok(d)
				} else if sharing == "mixed" {
					discover()
					list("kept")
					w["kept"] = dynamicSyncedAt(&b, deploymentPath+"/peer", configsPath, "kept", d)
				}
				var expected any
				if sharing == "mixed" {
					expected = object{key: "example"}
				}
				b.patch("peer", "3", expected).ok(d)
				var streams []request
				for _, r := range w {
					streams = append(streams, r)
				}
				stopManager(a, syscall.SIGTERM, streams...)
			})
		}
	}
	for name, extra := range map[string]string{
		"missing-source": strip, "unknown": " --strip-managed-fields=missing,lab.example/v1,Person",
		"duplicate-root": stripRoot + stripRoot, "duplicate-dynamic": watchValueFlag + strip + strip,
		"missing-kind": " --strip-managed-fields=dev-sync,v1", "extra": stripRoot + ",dev", "bare": " --strip-managed-fields",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", manager+extra, false).finish(true) })
	}
}
