package conformance

import (
	"net/http"
	"net/url"
	"syscall"
	"testing"
)

func TestManagerCacheReader(t *testing.T) {
	binary := clientBinary(t)
	const (
		count     = " --cache-count=dev-sync,apps/v1,Deployment,spec.source.keys,spec.binding.keys"
		value     = " --cache-value=owners,apps/v1,Deployment,spec.binding.keys,spec.source.keys"
		discovery = "/apis/lab.example/v1"
	)
	manager := func(t *testing.T, flags string) *reconcileAPI {
		return startRuntime(t, binary, "manager", flags, false)
	}
	// A mapped root gets a UID-pinned live read. The secondary objects
	// must only come from LIST and WATCH.
	start := func(t *testing.T, flags string, items []object) (*reconcileAPI, request, request) {
		t.Helper()
		a := manager(t, flags+sharedFlags)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.page("").ok(personList("root"))
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", items...))
		streams := a.ownedRequests(map[string]string{people: "root", deploymentPath: "deps"})
		return a, streams[people], streams[deploymentPath]
	}
	person := func(rv string, keys any, annotations object) object {
		p := indexedPerson("kai", rv, keys)
		p["metadata"].(object)["annotations"] = annotations
		return p
	}
	t.Run("distinct-matches-and-exact-labels", func(t *testing.T) {
		const selector = ",stable.example/team=blue,stage=prod,empty="
		deploy := func(name, rv string, keys any, team, stage string) object {
			d := indexedDeployment(name, rv, keys)
			d["metadata"].(object)["labels"] = object{"stable.example/team": team, "stage": stage, "empty": "", "extra": "ok"}
			return d
		}
		keys := []any{"red", "blue", "", "red"}
		missing := deploy("missing", "6", "blue", "blue", "prod")
		delete(missing["metadata"].(object)["labels"].(object), "empty")
		items := []object{
			deploy("both", "1", keys, "blue", "prod"),
			deploy("one", "2", "red", "blue", "prod"),
			deploy("other-team", "3", "red", "blueish", "prod"),
			deploy("staging", "4", "blue", "blue", "dev"),
			deploy("unrelated", "5", "blueish", "blue", "prod"),
			missing,
		}
		a, root, deps := start(t, devController+count+selector, items)
		p := person("7", keys, nil)
		root.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.patch("kai", "7", object{key: "2"}).ok(p)
		change := func(event string, item object, rv, before, after string) {
			t.Helper()
			deps.sendEvent(event, item)
			a.get("kai").ok(person(rv, keys, object{key: before}))
			a.patch("kai", rv, object{key: after}).ok(person(rv, keys, object{key: after}))
		}
		change("MODIFIED", deploy("staging", "8", "blue", "blue", "prod"), "9", "2", "3")
		change("MODIFIED", deploy("both", "10", "other", "blue", "prod"), "11", "3", "2")
		change("DELETED", ownedItem("Deployment", "one", "12"), "13", "2", "1")
		change("MODIFIED", deploy("staging", "14", "blue", "red", "prod"), "15", "1", "0")
		stopManager(a, syscall.SIGTERM, root, deps)
	})
	t.Run("root-key-changes", func(t *testing.T) {
		items := []object{indexedDeployment("first", "1", "x"), indexedDeployment("second", "2", []string{"x", "y"})}
		a, root, deps := start(t, devController+count, items)
		empty := person("3", []any{nil, 4, ""}, nil)
		root.sendEvent("ADDED", empty)
		a.patch("kai", "3", object{key: "0"}).ok(empty)
		x := person("4", "x", object{key: "0"})
		root.sendEvent("MODIFIED", x)
		a.get("kai").ok(x)
		a.patch("kai", "4", object{key: "2"}).ok(x)
		y := person("5", "y", object{key: "2"})
		root.sendEvent("MODIFIED", y)
		a.get("kai").ok(y)
		a.patch("kai", "5", object{key: "1"}).ok(y)
		absent := ownerRoot("kai")
		absent["metadata"].(object)["resourceVersion"] = "6"
		root.sendEvent("MODIFIED", absent)
		a.patch("kai", "6", object{key: "0"}).ok(absent)
		stopManager(a, syscall.SIGTERM, root, deps)
	})
	t.Run("relist-replaces-index", func(t *testing.T) {
		items := []object{indexedDeployment("old", "1", "x"), indexedDeployment("move", "2", "x")}
		a, root, deps := start(t, devController+count, items)
		p := person("3", "x", nil)
		root.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.patch("kai", "3", object{key: "2"}).ok(p)
		deps.sendEvent("ERROR", exchange{}.reject(410).response)
		close(deps.done)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "fresh", indexedDeployment("move", "4", "y"), indexedDeployment("new", "5", "x")))
		// Accept the resumed watch and live read in either order. Hold the
		// read until both arrive so a repair cannot race the resumed watch.
		read, resumed := a.receive("GET", "root or watch"), a.receive("GET", "root or watch")
		if read.URL.Path == deploymentPath {
			read, resumed = resumed, read
		}
		if read.Method != "GET" || read.URL.Path != people+"/kai" || resumed.Method != "GET" || resumed.URL.Path != deploymentPath {
			t.Fatalf("unexpected requests %s %s and %s %s", read.Method, read.URL, resumed.Method, resumed.URL)
		}
		a.checkRequest(read, nil)
		a.checkRequest(resumed, url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {"fresh"}})
		resumed.ResponseWriter.(http.Flusher).Flush()
		read.ok(person("6", "x", object{key: "2"}))
		a.patch("kai", "6", object{key: "1"}).ok(person("7", "x", object{key: "1"}))
		stopManager(a, syscall.SIGTERM, root, resumed)
	})
	t.Run("value-first-nonempty-and-delete", func(t *testing.T) {
		items := []object{indexedDeployment("backup", "1", "fallback"), indexedDeployment("site", "2", []any{"", nil, 3, "zulu", "alpha"})}
		a, root, deps := start(t, ownerController+value, items)
		keys := []any{"", nil, "site", "backup"}
		p := person("3", keys, object{key: "unmanaged"})
		root.sendEvent("ADDED", p)
		a.get("kai").ok(p)
		a.patch("kai", "3", object{ownerKey: "zulu"}).ok(p)
		deps.sendEvent("MODIFIED", indexedDeployment("site", "4", "changed"))
		updated := person("5", keys, object{ownerKey: "zulu"})
		a.get("kai").ok(updated)
		a.patch("kai", "5", object{ownerKey: "changed"}).ok(updated)
		deps.sendEvent("DELETED", ownedItem("Deployment", "site", "6"))
		// The backup exists but the first root key no longer resolves.
		before := person("7", keys, object{ownerKey: "changed", key: "unmanaged"})
		a.get("kai").ok(before)
		a.patch("kai", "7", object{ownerKey: nil}).ok(before)
		backup := person("8", "backup", nil)
		root.sendEvent("MODIFIED", backup)
		a.get("kai").ok(backup)
		a.patch("kai", "8", object{ownerKey: "fallback"}).ok(backup)
		deps.sendEvent("MODIFIED", indexedDeployment("backup", "9", []any{nil, 3, ""}))
		last := person("10", "backup", object{ownerKey: "fallback"})
		a.get("kai").ok(last)
		a.patch("kai", "10", nil).ok(last)
		stopManager(a, syscall.SIGTERM, root, deps)
	})
	t.Run("live-uid-and-binding", func(t *testing.T) {
		a, root, deps := start(t, ownerController+value, []object{indexedDeployment("other", "1", "fresh")})
		p := person("2", "site", object{ownerKey: "old"})
		root.sendEvent("ADDED", p)
		a.patch("kai", "2", nil).ok(p)
		deps.sendEvent("ADDED", indexedDeployment("site", "3", "stale"))
		replacement := person("4", "site", nil)
		replacement["metadata"].(object)["uid"] = "replacement"
		a.get("kai").ok(replacement)
		deps.sendEvent("MODIFIED", indexedDeployment("site", "5", "different"))
		// Use the latest root fields, even if its watch has not caught up.
		live := person("6", "other", nil)
		a.get("kai").ok(live)
		a.patch("kai", "6", object{ownerKey: "fresh"}).ok(live)
		stopManager(a, syscall.SIGTERM, root, deps)
	})
	t.Run("cluster-source", func(t *testing.T) {
		a := manager(t, devController+sharedFlags+" --cache-value=dev-sync,v1,Namespace,spec.name,metadata.uid")
		a.discover(discovery, groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		a.failed("dev-sync")
	})
	const valid = devController + sharedFlags
	for name, flags := range map[string]string{
		"missing-share":      devController + informerFlags + count,
		"missing-watch":      ownerController + " --share-informers --cache" + value,
		"missing-cache":      devController + " --share-informers --watch" + count,
		"unknown-controller": valid + value,
		"cluster-root":       clusterController + sharedFlags + " --cache-count=cluster-sync,v1,ConfigMap,metadata.name,spec.name",
		"both-policies":      valid + count + " --cache-value=dev-sync,v1,ConfigMap,spec.name,data.value",
		"duplicate-policy":   ownerController + sharedFlags + value + value,
		"duplicate-root":     valid + " --cache-value=dev-sync,lab.example/v1,Person,spec.name,spec.name",
		"duplicate-map":      valid + count + mapDeployment,
		"duplicate-owned":    valid + " " + ownsDeployment + count,
		"short-count":        valid + " --cache-count=dev-sync,apps/v1,Deployment,spec.keys",
		"extra-value":        ownerController + sharedFlags + value + ",team=blue",
		"event-path":         valid + " --cache-count=dev-sync,apps/v1,Deployment,spec..keys,spec.keys",
		"root-path":          valid + " --cache-value=dev-sync,v1,ConfigMap,spec.,data.owner",
		"value-path":         valid + " --cache-value=dev-sync,v1,ConfigMap,spec.name,data[owner]",
		"duplicate-label":    valid + count + ",team=blue,team=green",
		"missing-equals":     valid + count + ",team",
		"missing-key":        valid + count + ",=prod",
		"bad-prefix":         valid + count + ",Bad_Prefix/team=dev",
		"bad-key":            valid + count + ",a/b/c=dev",
		"bad-label-value":    valid + count + ",team=blue!",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { manager(t, flags).finish(true) })
	}
}
