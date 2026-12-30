package conformance

import (
	"io"
	"net/url"
	"syscall"
	"testing"
)

func TestManagerMetadata(t *testing.T) {
	binary := clientBinary(t)
	const (
		projection = " --metadata-only=dev-sync,v1,ConfigMap"
		manager    = devController + sharedFlags
		reference  = " --map=dev-sync,v1,ConfigMap,metadata.name,spec.binding.keys"
		value      = " --cache-value=dev-sync,v1,ConfigMap,spec.binding.keys,metadata.annotations[\"lab.example/color\"]"
		ordinary   = "application/json"
		discovery  = "/apis/lab.example/v1"
	)
	discover := func(a *reconcileAPI, path, resources, root string) {
		a.t.Helper()
		a.root = root
		r := expectAccept(a.t, a.expect("GET", path, nil), ordinary)
		io.WriteString(r.ResponseWriter, resources)
		close(r.done)
	}
	setup := func(t *testing.T, flags string, roots ...object) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", manager+projection+flags, false)
		discover(a, discovery, groupDiscovery, people)
		discover(a, "/api/v1", coreDiscovery, people)
		expectAccept(t, a.page(""), ordinary).ok(personList("roots", roots...))
		return a
	}
	configs := func(a *reconcileAPI) request {
		a.t.Helper()
		return expectAccept(a.t, a.expect("GET", configsPath, nil), acceptPartialList)
	}
	streams := func(a *reconcileAPI, rv string) (request, request) {
		a.t.Helper()
		s := a.ownedRequests(map[string]string{people: "roots", configsPath: rv})
		return expectAccept(a.t, s[people], ordinary), expectAccept(a.t, s[configsPath], acceptPartial)
	}
	config := func(rv, color string) object {
		c := dynamicConfig("site", rv, "private")
		c["metadata"].(object)["annotations"] = object{"lab.example/color": color}
		c["metadata"].(object)["labels"] = object{"team": "blue"}
		return c
	}
	t.Run("null-items-watch", func(t *testing.T) {
		p := indexedPerson("kai", "1", "site")
		a := setup(t, reference, p)
		page := partialList("225")
		page["items"] = nil
		configs(a).ok(page)
		root, stream := streams(a, "225")
		stream.sendEvent("ADDED", partialObject(config("226", "blue")))
		expectAccept(t, a.get("kai"), ordinary).ok(p)
		stopManager(a, syscall.SIGTERM, root, stream)
	})
	t.Run("reader-relist-and-bookmark", func(t *testing.T) {
		a := setup(t, value)
		configs(a).reject(503)
		// A typed LIST may omit GVK on items. Preserve annotations for field lookup.
		configs(a).ok(partialList("items", object{"metadata": config("1", "blue")["metadata"]}))
		root, stream := streams(a, "items")
		p := indexedPerson("kai", "2", "site")
		root.sendEvent("ADDED", p)
		expectAccept(t, a.get("kai"), ordinary).ok(p)
		a.patch("kai", "2", object{key: "blue"}).ok(p)
		stream.sendEvent("MODIFIED", config("3", "red"))
		p = indexedPerson("kai", "4", "site")
		expectAccept(t, a.get("kai"), ordinary).ok(p)
		a.patch("kai", "4", object{key: "red"}).ok(p)
		stream.sendEvent("BOOKMARK", partialObject(object{"metadata": object{"resourceVersion": "bookmark+/="}}))
		close(stream.done)
		resume := func() request {
			return expectAccept(t, a.expect("GET", configsPath, url.Values{"watch": {"true"}, "resourceVersion": {"bookmark+/="}, "allowWatchBookmarks": {"true"}}), acceptPartial)
		}
		resume().reject(429)
		resume().reject(410)
		configs(a).ok(snapshot("fresh", config("5", "green")).response)
		p = indexedPerson("kai", "6", "site")
		resumed := expectAccept(t, dynamicSynced(a, configsPath, "fresh", p), acceptPartial)
		a.patch("kai", "6", object{key: "green"}).ok(p)
		stopManager(a, syscall.SIGTERM, root, resumed)
	})
	t.Run("payload-not-indexed", func(t *testing.T) {
		a := setup(t, " --cache-count=dev-sync,v1,ConfigMap,data.value,spec.binding.keys")
		configs(a).ok(snapshot("items", config("1", "blue")).response)
		root, stream := streams(a, "items")
		p := indexedPerson("kai", "2", "private")
		root.sendEvent("ADDED", p)
		a.patch("kai", "2", object{key: "0"}).ok(p)
		stream.sendEvent("ADDED", dynamicConfig("other", "3", "private"))
		close(stream.done)
		next := expectAccept(t, a.ownedRequests(map[string]string{configsPath: "3"})[configsPath], acceptPartial)
		stopManager(a, syscall.SIGTERM, root, next)
	})
	for mode, flag := range map[string]string{
		"owns":     " --owns=dev-sync,v1,ConfigMap",
		"map":      reference,
		"map-from": " --map-from=dev-sync,v1,ConfigMap,dev,metadata.name,spec.binding.keys",
	} {
		t.Run(mode, func(t *testing.T) {
			p := indexedPerson("kai", "1", "site")
			a := setup(t, flag, p)
			configs(a).ok(partialList("items"))
			root, stream := streams(a, "items")
			c := config("2", "blue")
			c["metadata"].(object)["ownerReferences"] = []object{controllerRef(p)}
			stream.sendEvent("ADDED", partialObject(c))
			live := indexedPerson("kai", "3", "site")
			live["spec"].(object)["message"] = "changed"
			expectAccept(t, a.get("kai"), ordinary).ok(live)
			a.patch("kai", "3", object{key: "changed"}).ok(live)
			stopManager(a, syscall.SIGTERM, root, stream)
		})
	}
	t.Run("static-projection-separation", func(t *testing.T) {
		// Both controllers map the same name, but only the full-object store
		// can supply data.value. A projection must not merge their caches.
		flags := manager + projection + " " + ownerController + " --cache-value=dev-sync,v1,ConfigMap,spec.binding.keys,data.value --cache-value=owners,v1,ConfigMap,spec.binding.keys,data.value"
		a := startRuntime(t, binary, "manager", flags, false)
		for range 2 {
			discover(a, discovery, groupDiscovery, people)
			discover(a, "/api/v1", coreDiscovery, people)
		}
		expectAccept(t, a.page(""), ordinary).ok(personList("roots"))
		configs(a).ok(snapshot("partial", config("1", "blue")).response)
		expectAccept(t, a.expect("GET", configsPath, nil), ordinary).ok(snapshot("full", config("1", "blue")).response)
		w := a.scopedWatches(map[string]watchScope{"roots": {people, true}, "partial": {configsPath, false}, "full": {configsPath, false}})
		expectAccept(t, w["partial"], acceptPartial)
		expectAccept(t, w["full"], ordinary)
		p := indexedPerson("kai", "2", "site")
		w["roots"].sendEvent("ADDED", p)
		// Block both live reads so the two writes can arrive in either order.
		left, right := a.get("kai"), a.get("kai")
		expectAccept(t, left, ordinary).ok(p)
		expectAccept(t, right, ordinary).ok(p)
		wantClear, wantValue := true, true
		for range 2 {
			r := a.expect("PATCH", people+"/kai", nil)
			body := readPatch(t, r.Request)
			meta, _ := body["metadata"].(object)
			ann, has := meta["annotations"]
			m, _ := ann.(object)
			switch {
			case has && ann == nil && wantClear:
				wantClear = false
			case m[ownerKey] == "private" && len(m) == 1 && wantValue:
				wantValue = false
			default:
				t.Fatalf("unexpected projected repair %#v", body)
			}
			r.ok(p)
		}
		stopManager(a, syscall.SIGTERM, w["roots"], w["partial"], w["full"])
	})
	for _, mode := range []string{"dynamic-shared", "dynamic-projection-separation"} {
		t.Run(mode, func(t *testing.T) {
			peer := " --controller=peer,apps/v1,Deployment,dev,message"
			if mode == "dynamic-shared" {
				peer += " --watch-count=peer,v1,ConfigMap,metadata.labels.team,spec.source.keys --metadata-only=peer,v1,ConfigMap"
			} else {
				peer += " --watch-value=peer,v1,ConfigMap,spec.source.keys,data.value"
			}
			a := startRuntime(t, binary, "manager", manager+projection+watchValueFlag+peer, false)
			discover(a, discovery, groupDiscovery, people)
			discover(a, "/apis/apps/v1", appsDiscovery, deploymentPath)
			b := *a
			a.root = people
			a.page("").ok(personList("persons"))
			b.page("").ok(ownedList("Deployment", "deploys"))
			roots := a.scopedWatches(map[string]watchScope{"persons": {people, true}, "deploys": {deploymentPath, true}})
			p := indexedPerson("kai", "1", "site")
			roots["persons"].sendEvent("ADDED", p)
			discover(a, "/api/v1", coreDiscovery, people)
			configs(a).ok(snapshot("items", config("2", "blue")).response)
			stream := expectAccept(t, dynamicSynced(a, configsPath, "items", p), acceptPartial)
			a.patch("kai", "1", nil).ok(p)
			lookup := "blue"
			if mode == "dynamic-projection-separation" {
				lookup = "site"
			}
			dep := indexedDeployment("peer", "3", lookup)
			dep["metadata"].(object)["labels"] = object{label: "true"}
			roots["deploys"].sendEvent("ADDED", dep)
			if mode == "dynamic-projection-separation" {
				discover(&b, "/api/v1", coreDiscovery, deploymentPath)
				expectAccept(t, b.expect("GET", configsPath, nil), ordinary).ok(snapshot("full", config("2", "blue")).response)
				full := expectAccept(t, dynamicSyncedAt(&b, deploymentPath+"/peer", configsPath, "full", dep), ordinary)
				b.patch("peer", "3", object{key: "private"}).ok(dep)
				stopManager(a, syscall.SIGTERM, roots["persons"], roots["deploys"], stream, full)
				return
			}
			b.patch("peer", "3", object{key: "1"}).ok(dep)
			stream.sendEvent("DELETED", partialObject(indexedConfig("site", "4")))
			one, two := a.receive("GET", "live roots"), a.receive("GET", "live roots")
			if one.URL.Path == deploymentPath+"/peer" {
				one, two = two, one
			}
			if one.Method != "GET" || two.Method != "GET" || one.URL.Path != people+"/kai" || two.URL.Path != deploymentPath+"/peer" {
				t.Fatalf("unexpected roots %s %s", one.URL, two.URL)
			}
			a.checkRequest(one, nil)
			a.checkRequest(two, nil)
			delete(p["metadata"].(object), "annotations")
			expectAccept(t, one, ordinary).ok(p)
			expectAccept(t, two, ordinary).ok(dep)
			b.patch("peer", "3", object{key: "0"}).ok(dep)
			stopManager(a, syscall.SIGTERM, roots["persons"], roots["deploys"], stream)
		})
	}
	t.Run("static-shared", func(t *testing.T) {
		const peer = " --map=owners,v1,ConfigMap,metadata.name,spec.binding.keys --metadata-only=owners,v1,ConfigMap"
		a := startRuntime(t, binary, "manager", manager+projection+reference+" "+ownerController+peer, false)
		for range 2 {
			discover(a, discovery, groupDiscovery, people)
			discover(a, "/api/v1", coreDiscovery, people)
		}
		p := indexedPerson("kai", "1", "site")
		a.page("").ok(personList("roots", p))
		configs(a).ok(partialList("items"))
		root, stream := streams(a, "items")
		stream.sendEvent("ADDED", partialObject(config("2", "blue")))
		left, right := a.get("kai"), a.get("kai")
		expectAccept(t, left, ordinary).ok(p)
		expectAccept(t, right, ordinary).ok(p)
		stopManager(a, syscall.SIGTERM, root, stream)
	})
	t.Run("rollout", func(t *testing.T) {
		a := startRuntime(t, binary, "rollout", "dev --watch --metadata-only", false)
		discover(a, "/apis/apps/v1", rolloutDiscovery, deploymentPath)
		selector := reloadLabel + "=true"
		expectAccept(t, a.expect("GET", deploymentPath, url.Values{"labelSelector": {selector}}), ordinary).ok(ownedList("Deployment", "roots"))
		root := expectAccept(t, a.expect("GET", deploymentPath, url.Values{"labelSelector": {selector}, "watch": {"true"}, "resourceVersion": {"roots"}, "allowWatchBookmarks": {"true"}}), ordinary)
		p := rolloutRoot("Deployment", "1", object{"volumes": []object{{"configMap": object{"name": "site"}}}}, "")
		root.sendEvent("ADDED", p)
		discover(a, "/api/v1", coreDiscovery, deploymentPath)
		configs(a).ok(partialList("items", partialObject(config("2", "blue"))))
		stream := expectAccept(t, dynamicSyncedAt(a, deploymentPath+"/app", configsPath, "items", p), acceptPartial)
		rolloutPatch(a, deploymentPath, "1", `{"site":{"uid":"uid-site","resourceVersion":"2"}}`).ok(p)
		stopManager(a, syscall.SIGTERM, root, stream)
	})
	t.Run("requests", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", personVersion+" Person dev --metadata-only --watch", false)
		discover(a, discovery, groupDiscovery, people)
		expectAccept(t, a.expect("GET", people, nil), acceptPartialList).ok(partialList("roots"))
		r := expectAccept(t, a.scopedWatches(map[string]watchScope{"roots": {people, false}})["roots"], acceptPartial)
		p := ownerRoot("kai")
		r.sendEvent("ADDED", partialObject(p))
		expectAccept(t, a.get("kai"), acceptPartial).ok(p)
		r.sendEvent("DELETED", ownerRoot("other"))
		expectAccept(t, a.get("other"), acceptPartial).reject(404)
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("requests-wrong-scope", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", personVersion+" Person dev --metadata-only --max-attempts=2 --retry-base-ms=10", false)
		discover(a, discovery, groupDiscovery, people)
		expectAccept(t, a.expect("GET", people, nil), acceptPartialList).ok(partialList("roots", partialObject(ownerRoot("kai"))))
		for range 2 {
			expectAccept(t, a.get("kai"), acceptPartial).ok(partialObject(inNamespace("prod", ownerRoot("kai"))))
		}
		a.finish(false)
	})
	t.Run("wrong-item", func(t *testing.T) {
		a := setup(t, reference)
		configs(a).ok(partialList("items", ownerRoot("kai")))
		a.finish(true)
	})
	t.Run("wrong-watch-kind", func(t *testing.T) {
		a := setup(t, reference)
		configs(a).ok(partialList("items"))
		_, stream := streams(a, "items")
		stream.sendEvent("MODIFIED", ownerRoot("kai"))
		close(stream.done)
		a.finish(true)
	})
	for name, flags := range map[string]string{
		"unknown":      reference + " --metadata-only=unknown,v1,ConfigMap",
		"primary":      reference + " --metadata-only=dev-sync,lab.example/v1,Person",
		"undeclared":   projection,
		"duplicate":    reference + projection + projection,
		"missing-kind": reference + " --metadata-only=dev-sync,v1",
		"extra":        reference + projection + ",dev",
		"bare":         reference + " --metadata-only",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", manager+flags, false).finish(true) })
	}
	for name, tc := range map[string][2]string{
		"operator":          {"operator", "dev --watch --metadata-only"},
		"reconcile":         {"reconcile", personArgs + " --metadata-only"},
		"rollout-duplicate": {"rollout", "dev --watch --metadata-only --metadata-only"},
		"requests-assigned": {"requests", personVersion + " Person dev --metadata-only=true"},
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, tc[0], tc[1], false).finish(true) })
	}
}
