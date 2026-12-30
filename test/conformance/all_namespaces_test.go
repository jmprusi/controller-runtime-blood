package conformance

import (
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
)

const (
	allPeople      = "/apis/lab.example/v1/people"
	allDeployments = "/apis/apps/v1/deployments"
	allConfigs     = "/api/v1/configmaps"
	allGreetings   = "/apis/lab.example/v1/greetings"
	allController  = "--controller=dev-sync,lab.example/v1,Person,*,message"
)

// Only collections have global URLs. Identical names must be distinct in
// the queue, cache and indexes, and each live request has a concrete scope.
func inNamespace(ns string, o object) object {
	meta := o["metadata"].(object)
	meta["namespace"] = ns
	if uid, ok := meta["uid"].(string); ok {
		meta["uid"] = ns + "-" + uid
	}
	return o
}

func scopedPeople(a *reconcileAPI, ns string) *reconcileAPI {
	local := *a
	local.root = "/apis/lab.example/v1/namespaces/" + ns + "/people"
	return &local
}

func TestAllNamespaces(t *testing.T) {
	binary := clientBinary(t)
	const (
		discovery   = "/apis/lab.example/v1"
		personScope = personVersion + " Person --namespace=*"
	)
	manager := func(t *testing.T, flags string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", allController+sharedFlags+flags, false)
		a.discover(discovery, groupDiscovery, allPeople)
		return a
	}
	person := func(ns, rv, message string) object {
		p := inNamespace(ns, indexedPerson("kai", rv, "site"))
		p["spec"].(object)["message"] = message
		p["spec"].(object)["configName"] = "site"
		return p
	}
	t.Run("same-name-independent-workers", func(t *testing.T) {
		a := startReconcile(t, binary, personScope+" --cache --workers=2 --retry-base-ms=20", false)
		a.discover(discovery, groupDiscovery, allPeople)
		a.page("").ok(personList("roots", person("dev", "1", "left"), person("prod", "2", "right")))
		left, right := a.receive("PATCH", "dev or prod"), a.receive("PATCH", "prod or dev")
		if left.URL.Path == prodPeople+"/kai" {
			left, right = right, left
		}
		for r, ns := range map[request]string{left: "dev", right: "prod"} {
			if r.Method != "PATCH" || r.URL.Path != scopedPeople(a, ns).root+"/kai" {
				t.Fatalf("unexpected %s %s", r.Method, r.URL)
			}
			a.checkRequest(r, nil)
		}
		checkPatch(t, left.Request, object{"metadata": object{"resourceVersion": "1", "annotations": object{key: "left"}}})
		checkPatch(t, right.Request, object{"metadata": object{"resourceVersion": "2", "annotations": object{key: "right"}}})
		right.ok(person("prod", "3", "right"))
		left.reject(409)
		dev := scopedPeople(a, "dev")
		fresh := person("dev", "4", "updated")
		dev.get("kai").ok(fresh)
		dev.patch("kai", "4", object{key: "updated"}).ok(fresh)
		a.finish(false)
	})
	t.Run("live-get-identity", func(t *testing.T) {
		a := startReconcile(t, binary, personScope, false)
		a.discover(discovery, groupDiscovery, allPeople)
		a.page("").ok(personList("roots", person("prod", "1", "wanted")))
		scopedPeople(a, "prod").get("kai").ok(person("dev", "2", "wrong"))
		a.finish(true)
	})
	t.Run("retry-get-identity", func(t *testing.T) {
		a := startReconcile(t, binary, personScope+" --cache --retry-base-ms=20", false)
		a.discover(discovery, groupDiscovery, allPeople)
		a.page("").ok(personList("roots", person("prod", "1", "wanted")))
		prod := scopedPeople(a, "prod")
		prod.patch("kai", "1", object{key: "wanted"}).reject(409)
		prod.get("kai").ok(person("dev", "2", "wrong"))
		a.finish(true)
	})
	t.Run("disjoint-policies", func(t *testing.T) {
		a := manager(t, " "+ownerController)
		a.discover(discovery, groupDiscovery, allPeople)
		a.page("").ok(personList("global"))
		scopedPeople(a, "dev").page("").ok(personList("local"))
		streams := a.scopedWatches(map[string]watchScope{"global": {allPeople, true}, "local": {people, true}})
		stopManager(a, syscall.SIGTERM, streams["local"], streams["global"])
	})
	t.Run("shared-root-relist", func(t *testing.T) {
		a := manager(t, " --controller=owners,lab.example/v1,Person,*,owner --record-events")
		a.discover(discovery, groupDiscovery, allPeople)
		a.page("").ok(personList("roots"))
		stream := a.watch("roots")
		p := person("prod", "3", "updated")
		stream.sendEvent("ADDED", p)
		scopedPeople(a, "prod").patch("kai", "3", object{key: "updated"}).ok(p)
		a.expectEvent("dev-sync", "dev-sync", p).ok(object{"kind": "Event", "apiVersion": "events.k8s.io/v1"})
		stream.sendEvent("ERROR", exchange{}.reject(410).response)
		close(stream.done)
		a.page("").ok(personList("fresh", person("dev", "4", "current")))
		resumed := a.watch("fresh")
		q := person("dev", "5", "current")
		q["spec"].(object)["owner"] = "team"
		resumed.sendEvent("MODIFIED", q)
		scopedPeople(a, "dev").patch("kai", "5", object{ownerKey: "team"}).ok(q)
		a.expectEvent("owners", "owners", q).ok(object{"kind": "Event", "apiVersion": "events.k8s.io/v1"})
		stopManager(a, syscall.SIGTERM, resumed)
	})
	t.Run("owner-map-and-tombstones", func(t *testing.T) {
		a := manager(t, " "+ownsDeployment+mapConfigs)
		a.discover("/apis/apps/v1", appsDiscovery, allPeople)
		a.discover("/api/v1", coreDiscovery, allPeople)
		dev, prod := person("dev", "1", "current"), person("prod", "2", "current")
		a.page("").ok(personList("roots", dev, prod))
		a.expect("GET", allDeployments, nil).ok(ownedList("Deployment", "deps"))
		a.expect("GET", allConfigs, nil).ok(snapshot("maps").response)
		streams := a.scopedWatches(map[string]watchScope{"roots": {allPeople, true}, "deps": {allDeployments, false}, "maps": {allConfigs, false}})
		roots, deps, configs := streams["roots"], streams["deps"], streams["maps"]
		// A matching UID from a different namespace cannot authorize a route.
		deps.sendEvent("ADDED", inNamespace("prod", ownedItem("Deployment", "web", "3", controllerRef(dev))))
		close(deps.done)
		deps = a.scopedWatches(map[string]watchScope{"3": {allDeployments, false}})["3"]
		deps.sendEvent("MODIFIED", inNamespace("prod", ownedItem("Deployment", "web", "4", controllerRef(prod))))
		scopedPeople(a, "prod").get("kai").ok(prod)
		configs.sendEvent("ADDED", inNamespace("dev", indexedConfig("site", "5")))
		scopedPeople(a, "dev").get("kai").ok(dev)

		// Delete prod/kai and send an obsolete dev/kai tombstone. Advance
		// the root cursor before asking each secondary to route again.
		roots.sendEvent("DELETED", person("prod", "6", "current"))
		old := person("dev", "7", "current")
		old["metadata"].(object)["uid"] = "superseded"
		roots.sendEvent("DELETED", old)
		close(roots.done)
		roots = a.watch("7")
		configs.sendEvent("ADDED", inNamespace("prod", indexedConfig("site", "8")))
		close(configs.done)
		configs = a.scopedWatches(map[string]watchScope{"8": {allConfigs, false}})["8"]
		deps.sendEvent("ADDED", inNamespace("dev", ownedItem("Deployment", "web", "9", controllerRef(dev))))
		scopedPeople(a, "dev").get("kai").ok(dev)
		stopManager(a, syscall.SIGTERM, roots, deps, configs)
	})
	for _, mode := range []string{"count", "value"} {
		t.Run("cache-"+mode, func(t *testing.T) {
			fields := "spec.source.keys,spec.binding.keys"
			if mode == "value" {
				fields = "spec.binding.keys,spec.source.keys"
			}
			a := manager(t, " --cache-"+mode+"=dev-sync,apps/v1,Deployment,"+fields)
			a.discover("/apis/apps/v1", appsDiscovery, allPeople)
			a.page("").ok(personList("roots"))
			a.expect("GET", allDeployments, nil).ok(ownedList("Deployment", "deps",
				inNamespace("dev", indexedDeployment("site", "1", []string{"left", "site"})),
				inNamespace("prod", indexedDeployment("site", "2", []string{"right", "site"})),
				inNamespace("prod", indexedDeployment("extra", "3", "site"))))
			streams := a.scopedWatches(map[string]watchScope{"roots": {allPeople, true}, "deps": {allDeployments, false}})
			roots, deps := streams["roots"], streams["deps"]
			for _, row := range []struct{ ns, rv, count, value string }{{"dev", "4", "1", "left"}, {"prod", "5", "2", "right"}} {
				live := person(row.ns, row.rv, "current")
				roots.sendEvent("ADDED", live)
				local := scopedPeople(a, row.ns)
				local.get("kai").ok(live)
				want := row.count
				if mode == "value" {
					want = row.value
				}
				local.patch("kai", row.rv, object{key: want}).ok(live)
			}
			deps.sendEvent("DELETED", inNamespace("prod", ownedItem("Deployment", "site", "6")))
			prod := scopedPeople(a, "prod")
			live := person("prod", "7", "current")
			prod.get("kai").ok(live)
			var want any = object{key: "1"}
			if mode == "value" {
				want = nil
			}
			prod.patch("kai", "7", want).ok(live)
			stopManager(a, syscall.SIGTERM, roots, deps)
		})
	}
	for _, mode := range []string{"count", "value"} {
		t.Run("watch-"+mode, func(t *testing.T) {
			fields := "spec.source.keys,spec.binding.keys"
			if mode == "value" {
				fields = "spec.binding.keys,spec.source.keys"
			}
			a := manager(t, " --watch-"+mode+"=dev-sync,apps/v1,Deployment,"+fields)
			a.page("").ok(personList("roots"))
			roots := a.watch("roots")
			// Dynamic sources, unlike the static secondary above, are scoped
			// to the actual namespace of the subscribing root.
			subscribe := func(ns, rv, want string, items ...object) request {
				t.Helper()
				live := person(ns, rv, "current")
				roots.sendEvent("ADDED", live)
				a.discover("/apis/apps/v1", appsDiscovery, allPeople)
				path := "/apis/apps/v1/namespaces/" + ns + "/deployments"
				a.expect("GET", path, nil).ok(ownedList("Deployment", ns, items...))
				local := scopedPeople(a, ns)
				stream := dynamicSyncedAt(a, local.root+"/kai", path, ns, live)
				local.patch("kai", rv, object{key: want}).ok(live)
				return stream
			}
			left, right, updated := "1", "2", "1"
			if mode == "value" {
				left, right, updated = "left", "right", "revised"
			}
			dev := subscribe("dev", "1", left, inNamespace("dev", indexedDeployment("site", "d", []string{"left", "site"})))
			prod := subscribe("prod", "2", right, inNamespace("prod", indexedDeployment("site", "p", []string{"right", "site"})), inNamespace("prod", indexedDeployment("extra", "e", "site")))
			roots.sendEvent("DELETED", person("dev", "3", "current"))
			disconnected(t, dev)
			prod.sendEvent("MODIFIED", inNamespace("prod", indexedDeployment("site", "4", "revised")))
			live := person("prod", "5", "current")
			local := scopedPeople(a, "prod")
			local.get("kai").ok(live)
			local.patch("kai", "5", object{key: updated}).ok(live)
			stopManager(a, syscall.SIGTERM, roots, prod)
		})
	}
	t.Run("operator", func(t *testing.T) {
		a := startRuntime(t, binary, "operator", "* --watch --record-events", false)
		a.discover(discovery, greetingDiscovery, allGreetings)
		a.discover("/api/v1", coreDiscovery, allGreetings)
		a.expect("GET", allGreetings, nil).ok(greetingList("roots"))
		a.expect("GET", allConfigs, nil).ok(snapshot("children").response)
		streams := a.scopedWatches(map[string]watchScope{"roots": {allGreetings, false}, "children": {allConfigs, false}})
		roots, children := streams["roots"], streams["children"]
		for _, ns := range []string{"dev", "prod"} {
			p := inNamespace(ns, greeting("kai", ns, ns, greetingFinalizer))
			roots.sendEvent("ADDED", p)
			configs := "/api/v1/namespaces/" + ns + "/configmaps"
			a.expect("GET", configs+"/kai", nil).reject(404)
			create := inNamespace(ns, greetingConfig(p, "", ns))
			operatorMutation(a, "POST", configs, create).reply(exchange{status: 201, response: inNamespace(ns, greetingConfig(p, "child-"+ns, ns))})
			status := "/apis/lab.example/v1/namespaces/" + ns + "/greetings/kai/status"
			operatorMutation(a, "PATCH", status, object{"metadata": object{"resourceVersion": ns}, "status": greetingStatus(3, "Reconciled")}).ok(p)
			a.expectEventDetails("greetings", "greetings", p, object{"type": "Normal", "action": "Reconcile", "reason": "Reconciled", "note": "ConfigMap is ready"}).ok(object{"apiVersion": "events.k8s.io/v1", "kind": "Event"})
		}
		children.sendEvent("MODIFIED", inNamespace("prod", indexedConfig("kai", "next")))
		p := inNamespace("prod", greeting("kai", "latest", "prod", greetingFinalizer))
		p["status"] = greetingStatus(3, "Reconciled")
		a.expect("GET", "/apis/lab.example/v1/namespaces/prod/greetings/kai", nil).ok(p)
		a.expect("GET", "/api/v1/namespaces/prod/configmaps/kai", nil).ok(inNamespace("prod", greetingConfig(p, "latest", "prod")))
		stopManager(a, syscall.SIGTERM, roots, children)
	})
	for name, ns := range map[string]string{"missing": "", "wildcard": "*", "invalid": "../prod"} {
		for _, phase := range []string{"list", "watch"} {
			t.Run("invalid-"+phase+"-"+name, func(t *testing.T) {
				a := manager(t, "")
				p := person(ns, "1", "wrong")
				if ns == "" {
					delete(p["metadata"].(object), "namespace")
				}
				if phase == "list" {
					a.page("").ok(personList("roots", p))
				} else {
					a.page("").ok(personList("roots"))
					r := a.watch("roots")
					r.sendEvent("ADDED", p)
					close(r.done)
				}
				a.finish(true)
			})
		}
	}
	t.Run("reject-cluster", func(t *testing.T) {
		a := startReconcile(t, binary, "v1 Namespace --namespace=*", false)
		a.discover("/api/v1", coreDiscovery, namespaces)
		a.finish(true)
	})
	t.Run("reject-manager-cluster", func(t *testing.T) {
		a := startRuntime(t, binary, "manager", "--controller=cluster,v1,Namespace,*,message", false)
		a.discover("/api/v1", coreDiscovery, namespaces)
		a.finish(true)
	})
	for name, flags := range map[string]string{
		"wildcard-first": allController + " --controller=other,lab.example/v1,Person,dev,message",
		"concrete-first": "--controller=other,lab.example/v1,Person,dev,message " + allController,
	} {
		t.Run("reject-overlap-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", flags, false).finish(true)
		})
	}
	t.Run("reject-legacy", func(t *testing.T) {
		startScripted(t, binary, func(s *httptest.Server) []string {
			s.Start()
			return []string{strings.TrimPrefix(s.URL, "http://127.0.0.1:"), "*"}
		}).finish(true)
	})
	for _, args := range []string{"get " + personScope + " --name=kai", "list " + personScope, "watch " + personScope, "delete-collection " + personScope} {
		t.Run("reject-client-"+strings.Fields(args)[0], func(t *testing.T) {
			runClient(t, binary, clientCase{args: args})
		})
	}
}
