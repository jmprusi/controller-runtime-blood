package conformance

import (
	"io"
	"net/url"
	"reflect"
	"syscall"
	"testing"
)

func TestManagerStripStatus(t *testing.T) {
	binary := clientBinary(t)
	const (
		manager   = devController + sharedFlags
		discovery = "/apis/lab.example/v1"
		apps      = "/apis/apps/v1"
		source    = "dev-sync,apps/v1,Deployment"
		strip     = " --strip-status=" + source
		managed   = " --strip-managed-fields=" + source
		rootStrip = " --strip-status=dev-sync,lab.example/v1,Person"
		partial   = " --metadata-only=" + source
		reason    = "status.conditions[*].reason"
		static    = " --cache-value=" + source + ",spec.binding.keys," + reason
		dynamic   = " --watch-value=" + source + ",spec.binding.keys," + reason
	)
	dep := func(rv, value string) object {
		d := indexedDeployment("app", rv, "key")
		d["status"] = object{"conditions": []object{{"type": "Available", "status": "True", "reason": value}}}
		d["spec"].(object)["status"] = object{"reason": "nested"}
		d["metadata"].(object)["managedFields"] = []object{{"manager": "writer", "operation": "Update", "apiVersion": "apps/v1", "fieldsType": "FieldsV1", "fieldsV1": object{"f:spec": object{}}}}
		return d
	}
	start := func(t *testing.T, flags string) *reconcileAPI {
		t.Helper()
		a := startRuntime(t, binary, "manager", manager+flags, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover(apps, appsDiscovery, people)
		a.page("").ok(personList("roots"))
		return a
	}
	for name, policy := range map[string]struct {
		flags, path string
		want        any
	}{
		"retained":         {"", reason, object{key: "ready"}},
		"stripped":         {strip, reason, nil},
		"nested":           {strip, "spec.status.reason", object{key: "nested"}},
		"preserve-managed": {strip, "metadata.managedFields[*].manager", object{key: "writer"}},
		"compose-managed":  {managed + strip, "metadata.managedFields[*].manager", nil},
		"compose-status":   {strip + managed, reason, nil},
	} {
		t.Run(name, func(t *testing.T) {
			a := start(t, " --cache-value="+source+",spec.binding.keys,"+policy.path+policy.flags)
			d := dep("1", "ready")
			// Typed LIST entries may omit GVK.
			delete(d, "apiVersion")
			delete(d, "kind")
			a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", d))
			w := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps"})
			p := indexedPerson("kai", "2", "app")
			w[people].sendEvent("ADDED", p)
			a.get("kai").ok(p)
			a.patch("kai", "2", policy.want).ok(p)
			stopManager(a, syscall.SIGTERM, w[people], w[deploymentPath])
		})
	}
	for name, flag := range map[string]string{"strip": strip, "retain": ""} {
		t.Run("mapping-"+name, func(t *testing.T) {
			a := start(t, flag+" --map="+source+","+reason+",spec.binding.keys")
			a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps"))
			w := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps"})
			p := indexedPerson("kai", "1", "ready")
			w[people].sendEvent("ADDED", p)
			// A second, drifting root confirms that kai was indexed.
			other := indexedPerson("other", "2", "elsewhere")
			other["spec"].(object)["message"] = "changed"
			w[people].sendEvent("ADDED", other)
			a.patch("other", "2", object{key: "changed"}).ok(other)
			w[deploymentPath].sendEvent("ADDED", dep("3", "ready"))
			if flag == "" {
				a.get("kai").ok(p)
			}
			close(w[deploymentPath].done)
			next := a.ownedRequests(map[string]string{deploymentPath: "3"})[deploymentPath]
			stopManager(a, syscall.SIGTERM, w[people], next)
		})
		t.Run("dynamic-watch-list-"+name, func(t *testing.T) {
			a := startRuntime(t, binary, "manager", manager+dynamic+flag+" --watch-list --watch-label-selector="+source+",stage=prod", true)
			a.discover(discovery, groupDiscovery, people)
			initial := func(path, selector string) request {
				t.Helper()
				q := url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "sendInitialEvents": {"true"}, "resourceVersionMatch": {"NotOlderThan"}, "labelSelector": {selector}}
				return expectAccept(t, a.expect("GET", path, q), "application/json")
			}
			mark := func(r request, version, kind, rv string) {
				r.sendEvent("BOOKMARK", object{"apiVersion": version, "kind": kind, "metadata": object{"resourceVersion": rv, "annotations": object{"k8s.io/initial-events-end": "true"}}})
			}
			root := initial(people, label+"=true")
			root.sendEvent("ADDED", indexedPerson("kai", "1", "app"))
			mark(root, personVersion, "Person", "2")
			a.discover(apps, appsDiscovery, people)
			stream := initial(deploymentPath, "stage=prod")
			stream.sendEvent("ADDED", dep("3", "first"))
			mark(stream, "apps/v1", "Deployment", "4")
			repair := func(rv, value string) {
				t.Helper()
				p := indexedPerson("kai", rv, "app")
				a.get("kai").ok(p)
				var expected any
				if flag == "" {
					expected = object{key: value}
				}
				a.patch("kai", rv, expected).ok(p)
			}
			repair("5", "first")
			stream.sendEvent("MODIFIED", dep("6", "second"))
			repair("7", "second")
			stream.sendEvent("ERROR", exchange{}.reject(410).response)
			close(stream.done)
			expectAccept(t, a.expect("GET", deploymentPath, watchListQuery("stage=prod", "6")), "application/json").reject(422)
			a.expect("GET", deploymentPath, url.Values{"labelSelector": {"stage=prod"}}).ok(ownedList("Deployment", "fresh", dep("8", "third")))
			// As with a regular dynamic relist the watch and owner read may
			// start in either order. The new response replaces the snapshot.
			x, y := a.receive("GET", "watch or owner"), a.receive("GET", "watch or owner")
			if x.URL.Path == deploymentPath {
				x, y = y, x
			}
			if x.Method != "GET" || x.URL.Path != people+"/kai" || y.Method != "GET" || y.URL.Path != deploymentPath {
				t.Fatalf("unexpected %s and %s", x.URL, y.URL)
			}
			a.checkRequest(x, nil)
			a.checkRequest(y, url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {"fresh"}, "labelSelector": {"stage=prod"}})
			p := indexedPerson("kai", "9", "app")
			x.ok(p)
			var expected any
			if flag == "" {
				expected = object{key: "third"}
			}
			a.patch("kai", "9", expected).ok(p)
			stopManager(a, syscall.SIGTERM, root, y)
		})
	}
	t.Run("live-get-retains-status", func(t *testing.T) {
		const count = " --cache-count=dev-sync,v1,ConfigMap,metadata.name,status.config"
		a := startRuntime(t, binary, "manager", manager+count+rootStrip+" "+ownsDeployment, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover(apps, appsDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		a.page("").ok(personList("roots"))
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps"))
		a.expect("GET", configsPath, nil).ok(snapshot("items", indexedConfig("site", "1")).response)
		w := a.ownedRequests(map[string]string{people: "roots", deploymentPath: "deps", configsPath: "items"})
		p := ownerRoot("kai")
		p["status"] = object{"config": "site"}
		w[people].sendEvent("ADDED", p)
		a.patch("kai", "1", object{key: "0"}).ok(p)
		w[deploymentPath].sendEvent("ADDED", ownedItem("Deployment", "app", "2", controllerRef(p)))
		p["metadata"].(object)["resourceVersion"] = "3"
		a.get("kai").ok(p)
		a.patch("kai", "3", object{key: "1"}).ok(p)
		stopManager(a, syscall.SIGTERM, w[people], w[deploymentPath], w[configsPath])
	})
	for _, mode := range []string{"same", "mixed"} {
		t.Run("shared-"+mode, func(t *testing.T) {
			flags := manager + " " + ownerController + static + strip + " --cache-value=owners,apps/v1,Deployment,spec.binding.keys," + reason
			if mode == "same" {
				flags += " --strip-status=owners,apps/v1,Deployment"
			}
			a := startRuntime(t, binary, "manager", flags, false)
			for range 2 {
				a.discover(discovery, groupDiscovery, people)
				a.discover(apps, appsDiscovery, people)
			}
			a.page("").ok(personList("root"))
			a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "stripped", dep("1", "ready")))
			scopes := map[string]watchScope{"root": {people, true}, "stripped": {deploymentPath, false}}
			expected := map[string]any{key: nil, ownerKey: nil}
			if mode == "mixed" {
				a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "raw", dep("1", "ready")))
				scopes["raw"] = watchScope{deploymentPath, false}
				expected[ownerKey] = "ready"
			}
			w := a.scopedWatches(scopes)
			p := indexedPerson("kai", "2", "app")
			p["metadata"].(object)["annotations"] = object{key: "before", ownerKey: "before"}
			w["root"].sendEvent("ADDED", p)
			left, right := a.get("kai"), a.get("kai")
			left.ok(p)
			right.ok(p)
			for range 2 {
				r := a.expect("PATCH", people+"/kai", nil)
				body := readPatch(t, r.Request)
				for k, v := range expected {
					if reflect.DeepEqual(body, object{"metadata": object{"resourceVersion": "2", "annotations": object{k: v}}}) {
						delete(expected, k)
						break
					}
				}
				r.ok(p)
			}
			if len(expected) > 0 {
				t.Fatalf("missing repairs %v", expected)
			}
			var held []request
			for _, r := range w {
				held = append(held, r)
			}
			stopManager(a, syscall.SIGTERM, held...)
		})
	}
	t.Run("escaped-duplicate", func(t *testing.T) {
		a := start(t, static+strip)
		r := a.expect("GET", deploymentPath, nil)
		io.WriteString(r.ResponseWriter, `{"apiVersion":"apps/v1","kind":"DeploymentList","metadata":{"resourceVersion":"1"},"items":[{"metadata":{"namespace":"dev","name":"app","uid":"uid-1","resourceVersion":"1"},"status":{"phase":"a","ph\u0061se":"b"}}]}`)
		close(r.done)
		a.finish(true)
	})
	for name, extra := range map[string]string{
		"unknown":           " --strip-status=missing,lab.example/v1,Person",
		"unregistered":      strip,
		"duplicate-root":    rootStrip + rootStrip,
		"duplicate-dynamic": dynamic + strip + strip,
		"missing-kind":      " --strip-status=dev-sync,lab.example/v1",
		"extra":             rootStrip + ",dev",
		"bare":              " --strip-status",
		"partial-static":    static + strip + partial,
		"partial-dynamic":   dynamic + partial + strip,
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", manager+extra, false).finish(true) })
	}
}
