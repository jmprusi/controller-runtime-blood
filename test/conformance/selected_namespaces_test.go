package conformance

import (
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"syscall"
	"testing"
)

func TestSelectedNamespaces(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope        = "prod+dev"
		discovery    = "/apis/lab.example/v1"
		controller   = "--controller=sync,lab.example/v1,Person,"
		root         = controller + scope + ",message"
		manager      = root + sharedFlags
		reader       = personVersion + " Person " + scope
		prodConfigs  = "/api/v1/namespaces/prod/configmaps"
		prodGreeting = "/apis/lab.example/v1/namespaces/prod/greetings"
		prodDeploy   = "/apis/apps/v1/namespaces/prod/deployments"
	)
	start := func(t *testing.T, flags string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", manager+flags, false)
		a.discover(discovery, groupDiscovery, people)
		return a
	}
	person := func(ns, rv string) object { return inNamespace(ns, indexedPerson("kai", rv, "site")) }
	spaces := []string{"prod", "dev"}
	roots := func(a *reconcileAPI) {
		a.t.Helper()
		for _, ns := range spaces {
			scopedPeople(a, ns).page("").ok(personList(ns))
		}
	}
	watches := func() map[string]watchScope {
		return map[string]watchScope{"prod": {prodPeople, true}, "dev": {people, true}}
	}
	t.Run("overlapping-expiry", func(t *testing.T) {
		a, address := probedManager(t, binary, manager)
		a.discover(discovery, groupDiscovery, people)
		roots(a)
		w := a.scopedWatches(watches())
		checkProbe(t, address, "GET", "/readyz", 200)
		expire := func(ns string) request {
			t.Helper()
			w[ns].sendEvent("ERROR", exchange{}.reject(410).response)
			close(w[ns].done)
			return scopedPeople(a, ns).page("")
		}
		prod, dev := expire("prod"), expire("dev")
		checkProbe(t, address, "GET", "/readyz", 503)
		// Resume the second failure first. Its active watch proves the
		// replacement cache has been published while prod is still stale.
		dev.ok(personList("dev-fresh"))
		devWatch := a.watch("dev-fresh")
		checkProbe(t, address, "GET", "/readyz", 503)
		prod.ok(personList("prod-fresh"))
		prodWatch := scopedPeople(a, "prod").watch("prod-fresh")
		checkProbe(t, address, "GET", "/readyz", 200)
		stopManager(a, syscall.SIGTERM, devWatch, prodWatch)
	})
	t.Run("cache-isolation-and-expiry", func(t *testing.T) {
		const value = " --cache-value=sync,v1,ConfigMap,spec.binding.keys,data.value"
		a, address := probedManager(t, binary, manager+value)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		roots(a)
		a.expect("GET", prodConfigs, nil).ok(snapshot("cp", inNamespace("prod", dynamicConfig("site", "1", "prod-value"))).response)
		last := a.expect("GET", configsPath, nil)
		checkProbe(t, address, "GET", "/readyz", 503)
		last.ok(snapshot("cd", dynamicConfig("site", "2", "dev-value")).response)
		w := watches()
		w["cp"], w["cd"] = watchScope{prodConfigs, false}, watchScope{configsPath, false}
		stream := a.scopedWatches(w)
		checkProbe(t, address, "GET", "/readyz", 200)
		for _, ns := range spaces {
			p := person(ns, "3")
			b := scopedPeople(a, ns)
			stream[ns].sendEvent("ADDED", p)
			b.get("kai").ok(p)
			b.patch("kai", "3", object{key: ns + "-value"}).ok(p)
		}
		stream["cd"].sendEvent("ERROR", exchange{}.reject(410).response)
		close(stream["cd"].done)
		pending := a.expect("GET", configsPath, nil)
		checkProbe(t, address, "GET", "/readyz", 503)
		pending.ok(snapshot("new").response)
		live := person("dev", "4")
		resumed := dynamicSynced(a, configsPath, "new", live)
		a.patch("kai", "4", nil).ok(live)
		checkProbe(t, address, "GET", "/readyz", 200)
		// Completing the dev relist must leave both the prod root and its
		// same-name dependency in place on their original streams.
		stream["cp"].sendEvent("MODIFIED", inNamespace("prod", dynamicConfig("site", "5", "new-prod")))
		prod := scopedPeople(a, "prod")
		p := person("prod", "6")
		prod.get("kai").ok(p)
		prod.patch("kai", "6", object{key: "new-prod"}).ok(p)
		stopManager(a, syscall.SIGTERM, stream["dev"], stream["prod"], stream["cp"], resumed)
	})
	for mode, selector := range map[string]string{"share": "", "split": " --watch-field-selector=peer,lab.example/v1,Person,metadata.name=kai"} {
		t.Run("overlap-"+mode, func(t *testing.T) {
			const peer = " --controller=peer,lab.example/v1,Person,dev+qa,owner"
			a := start(t, peer+selector)
			a.discover(discovery, groupDiscovery, people)
			roots(a)
			qa := scopedPeople(a, "qa")
			list := func(path, rv string) {
				q := url.Values{"labelSelector": {label + "=true"}}
				if selector != "" {
					q.Set("fieldSelector", "metadata.name=kai")
				}
				a.expect("GET", path, q).ok(personList(rv))
			}
			want := map[string]string{"prod": prodPeople, "dev": people, "qa": qa.root}
			if selector != "" {
				list(people, "other-dev")
				want["other-dev"] = people
			}
			list(qa.root, "qa")
			streams := map[string]request{}
			for len(want) > 0 {
				r := a.receive("GET", "selected namespace")
				rv := r.URL.Query().Get("resourceVersion")
				if r.Method != "GET" || r.URL.Path != want[rv] {
					t.Fatalf("unexpected %s %s", r.Method, r.URL)
				}
				q := url.Values{"labelSelector": {label + "=true"}, "watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {rv}}
				if selector != "" && (rv == "qa" || rv == "other-dev") {
					q.Set("fieldSelector", "metadata.name=kai")
				}
				a.checkRequest(r, q)
				r.ResponseWriter.(http.Flusher).Flush()
				streams[rv] = r
				delete(want, rv)
			}
			p := person("dev", "1")
			p["spec"] = object{"message": "changed", "owner": "ops"}
			streams["dev"].sendEvent("ADDED", p)
			if selector != "" {
				a.patch("kai", "1", object{key: "changed"}).ok(p)
				streams["other-dev"].sendEvent("ADDED", p)
				a.patch("kai", "1", object{ownerKey: "ops"}).ok(p)
			} else {
				seen := map[string]string{key: "changed", ownerKey: "ops"}
				for range 2 {
					r := a.expect("PATCH", people+"/kai", nil)
					got := readPatch(t, r.Request)
					for k, v := range seen {
						if reflect.DeepEqual(got, object{"metadata": object{"resourceVersion": "1", "annotations": object{k: v}}}) {
							delete(seen, k)
							break
						}
					}
					r.ok(p)
				}
				if len(seen) != 0 {
					t.Fatalf("missing repairs %v", seen)
				}
			}
			var held []request
			for _, r := range streams {
				held = append(held, r)
			}
			stopManager(a, syscall.SIGTERM, held...)
		})
	}
	t.Run("owned", func(t *testing.T) {
		a := start(t, " --owns=sync,apps/v1,Deployment")
		a.discover("/apis/apps/v1", appsDiscovery, people)
		for _, ns := range spaces {
			scopedPeople(a, ns).page("").ok(personList(ns, person(ns, "1")))
		}
		a.expect("GET", prodDeploy, nil).ok(ownedList("Deployment", "dp"))
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "dd"))
		w := watches()
		w["dp"], w["dd"] = watchScope{prodDeploy, false}, watchScope{deploymentPath, false}
		s := a.scopedWatches(w)
		s["dd"].sendEvent("ADDED", ownedItem("Deployment", "app", "2", controllerRef(person("prod", "1"))))
		s["dd"].sendEvent("MODIFIED", ownedItem("Deployment", "app", "3", controllerRef(person("dev", "1"))))
		a.get("kai").ok(person("dev", "4"))
		s["dp"].sendEvent("ADDED", inNamespace("prod", ownedItem("Deployment", "app", "5", controllerRef(person("prod", "1")))))
		scopedPeople(a, "prod").get("kai").ok(person("prod", "6"))
		stopManager(a, syscall.SIGTERM, s["dp"], s["dd"], s["prod"], s["dev"])
	})
	t.Run("operator-map", func(t *testing.T) {
		a := startRuntime(t, binary, "operator", scope+" --watch", false)
		a.discover(discovery, greetingDiscovery, greetings)
		a.discover("/api/v1", coreDiscovery, greetings)
		for _, pair := range [][2]string{{"prod", prodGreeting}, {"dev", greetings}} {
			p := inNamespace(pair[0], greeting("kai", "1", nil))
			p["status"] = greetingStatus(3, "InvalidSpec")
			a.expect("GET", pair[1], nil).ok(greetingList(pair[0], p))
		}
		a.expect("GET", prodConfigs, nil).ok(snapshot("cp").response)
		a.expect("GET", configsPath, nil).ok(snapshot("cd").response)
		s := a.scopedWatches(map[string]watchScope{"prod": {prodGreeting, false}, "dev": {greetings, false}, "cp": {prodConfigs, false}, "cd": {configsPath, false}})
		s["cp"].sendEvent("ADDED", inNamespace("prod", indexedConfig("kai", "2")))
		p := inNamespace("prod", greeting("kai", "3", "hello", greetingFinalizer))
		a.expect("GET", prodGreeting+"/kai", nil).ok(p)
		child := greetingConfig(p, "4", "hello")
		child["metadata"].(object)["namespace"] = "prod"
		a.expect("GET", prodConfigs+"/kai", nil).ok(child)
		operatorMutation(a, "PATCH", prodGreeting+"/kai/status", object{"metadata": object{"resourceVersion": "3"}, "status": greetingStatus(3, "Reconciled")}).ok(p)
		stopManager(a, syscall.SIGTERM, s["prod"], s["dev"], s["cp"], s["cd"])
	})
	t.Run("requests-metadata", func(t *testing.T) {
		args := reader + " --watch --enqueue-after-ms=100 --enqueue-key=prod/kai --metadata-only"
		a := startRuntime(t, binary, "requests", args, false)
		a.discover(discovery, groupDiscovery, people)
		for _, ns := range spaces {
			expectAccept(t, a.expect("GET", scopedPeople(a, ns).root, nil), acceptPartialList).ok(partialList(ns))
		}
		s := a.scopedWatches(map[string]watchScope{"prod": {prodPeople, false}, "dev": {people, false}})
		expectAccept(t, s["prod"], acceptPartial)
		expectAccept(t, s["dev"], acceptPartial)
		expectAccept(t, scopedPeople(a, "prod").get("kai"), acceptPartial).reject(404)
		s["dev"].sendEvent("ADDED", partialObject(person("dev", "1")))
		expectAccept(t, a.get("kai"), acceptPartial).reject(404)
		stopManager(a, syscall.SIGTERM, s["prod"], s["dev"])
	})
	t.Run("rollout-dynamic", func(t *testing.T) {
		a := startRuntime(t, binary, "rollout", scope+" --watch", false)
		a.discover("/apis/apps/v1", rolloutDiscovery, deploymentPath)
		paths := map[string]string{"dev": deploymentPath, "prod": prodDeploy}
		for _, ns := range spaces {
			a.expect("GET", paths[ns], url.Values{"labelSelector": {reloadLabel + "=true"}}).ok(ownedList("Deployment", ns))
		}
		s := map[string]request{}
		for range 2 {
			r := a.receive("GET", "rollout watch")
			ns := r.URL.Query().Get("resourceVersion")
			if r.Method != "GET" || r.URL.Path != paths[ns] || s[ns].Request != nil {
				t.Fatalf("unexpected %s %s", r.Method, r.URL)
			}
			a.checkRequest(r, url.Values{"labelSelector": {reloadLabel + "=true"}, "watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {ns}})
			s[ns] = r
		}
		for _, ns := range spaces {
			pod := object{"volumes": []object{{"configMap": object{"name": "site"}}}}
			p := inNamespace(ns, rolloutRoot("Deployment", "1", pod, ""))
			s[ns].sendEvent("ADDED", p)
			a.discover("/api/v1", coreDiscovery, paths[ns])
			path := "/api/v1/namespaces/" + ns + "/configmaps"
			a.expect("GET", path, nil).ok(snapshot(ns+"-configs", inNamespace(ns, indexedConfig("site", "2"))).response)
			s[ns+"-configs"] = dynamicSyncedAt(a, paths[ns]+"/app", path, ns+"-configs", p)
			rolloutPatch(a, paths[ns], "1", `{"site":{"uid":"`+ns+`-uid-site","resourceVersion":"2"}}`).ok(p)
		}
		stopManager(a, syscall.SIGTERM, s["prod"], s["dev"], s["prod-configs"], s["dev-configs"])
	})
	t.Run("wrong-list-scope", func(t *testing.T) {
		a := start(t, "")
		scopedPeople(a, "prod").page("").ok(personList("prod", person("dev", "1")))
		a.finish(true)
	})
	for _, ns := range []string{"dev", "qa"} {
		t.Run("wrong-prod-watch-"+ns, func(t *testing.T) {
			a := start(t, "")
			roots(a)
			w := a.scopedWatches(watches())
			w["prod"].sendEvent("ADDED", person(ns, "1"))
			close(w["prod"].done)
			a.finish(true)
			disconnected(t, w["dev"])
		})
	}
	t.Run("cluster-scope", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", "--controller=sync,v1,Namespace,"+scope+",message"+sharedFlags, false)
		a.discover("/api/v1", coreDiscovery, namespaces)
		a.finish(true)
	})
	ns := make([]string, 33)
	for i := range ns {
		ns[i] = fmt.Sprintf("ns%d", i)
	}
	for name, selection := range map[string]string{
		"duplicate": "dev+dev", "empty-first": "+dev", "empty-last": "dev+", "empty-mid": "prod++dev", "uppercase": "prod+Bad",
		"dot": "prod+bad.ns", "wildcard": "*+prod", "cluster": "dev+-", "many": strings.Join(ns, "+"),
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", controller+selection+",message"+sharedFlags, false).finish(true)
		})
	}
	for name, tc := range map[string][2]string{
		"unshared": {"manager", root + informerFlags}, "once": {"manager", root + " --cache"}, "live": {"manager", root + " --watch"},
		"operator": {"operator", scope}, "requests": {"requests", reader}, "reconcile": {"reconcile", personVersion + " Person --namespace=" + scope + informerFlags},
		"unqualified": {"requests", reader + " --watch --enqueue-key=kai"}, "unselected": {"requests", reader + " --watch --enqueue-key=qa/kai"},
		"overlap":        {"manager", manager + " --controller=peer,lab.example/v1,Person,dev+qa,message"},
		"overlap-single": {"manager", manager + " " + devController},
		"overlap-all":    {"manager", manager + " " + allController},
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, tc[0], tc[1], false).finish(true) })
	}
}
