package conformance

import (
	"net/url"
	"strings"
	"syscall"
	"testing"
)

func TestManagerDynamicInformerFields(t *testing.T) {
	binary := clientBinary(t)
	const (
		count = " --watch-count=dev-sync,apps/v1,Deployment,spec.source.keys,spec.binding.keys"
		valid = devController + sharedFlags
	)
	load := func(t *testing.T, filters string, keys any, want string, items ...object) (*reconcileAPI, request, request) {
		t.Helper()
		a, root := startDynamic(t, binary, count+filters)
		root.sendEvent("ADDED", indexedPerson("kai", "1", keys))
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", items...))
		live := indexedPerson("kai", "2", keys)
		stream := dynamicSynced(a, deploymentPath, "deps", live)
		a.patch("kai", "2", object{key: want}).ok(live)
		return a, root, stream
	}
	t.Run("lazy-start-and-miss", func(t *testing.T) {
		missing, disabled, terminating := indexedPerson("missing", "1", "x"), indexedPerson("off", "2", "x"), indexedPerson("deleting", "3", "x")
		delete(missing["metadata"].(object), "uid")
		delete(disabled["metadata"].(object), "labels")
		terminating["metadata"].(object)["deletionTimestamp"] = "2025-01-02T03:04:05Z"
		a, root := startDynamic(t, binary, count, missing, disabled, terminating)
		empty := indexedPerson("kai", "4", []any{"", 3, nil})
		root.sendEvent("ADDED", empty)
		a.patch("kai", "4", object{key: "0"}).ok(empty)
		root.sendEvent("MODIFIED", indexedPerson("kai", "5", "x"))
		a.discover("/apis/apps/v1", appsDiscovery, people)
		page := ownedList("Deployment", "deps", indexedDeployment("other", "6", "y"))
		page["metadata"].(object)["continue"] = "p+/="
		a.expect("GET", deploymentPath, nil).ok(page)
		a.expect("GET", deploymentPath, url.Values{"continue": {"p+/="}}).ok(ownedList("Deployment", "deps"))
		// A synchronized miss still requires a UID-pinned read of the root.
		live := indexedPerson("kai", "7", "x")
		stream := dynamicSynced(a, deploymentPath, "deps", live)
		a.patch("kai", "7", object{key: "0"}).ok(live)
		stream.sendEvent("ADDED", indexedDeployment("first", "8", "x"))
		next := indexedPerson("kai", "9", "x")
		a.get("kai").ok(next)
		a.patch("kai", "9", object{key: "1"}).ok(next)
		stopManager(a, syscall.SIGTERM, root, stream)
	})
	t.Run("distinct-union-and-labels", func(t *testing.T) {
		const labels = ",stable.example/team=blue,stage=prod,empty="
		dep := func(name, rv string, keys any, team, stage string) object {
			p := indexedDeployment(name, rv, keys)
			p["metadata"].(object)["labels"] = object{"stable.example/team": team, "stage": stage, "empty": "", "extra": "ok"}
			return p
		}
		keys := []any{"red", "team/a+b", "red", "", nil, 3}
		missing := dep("missing", "5", "red", "blue", "prod")
		delete(missing["metadata"].(object)["labels"].(object), "empty")
		a, root, stream := load(t, labels, keys, "2",
			dep("both", "1", keys, "blue", "prod"),
			dep("second", "2", "team/a+b", "blue", "prod"),
			dep("other-team", "3", "red", "blueish", "prod"),
			dep("other-stage", "4", "red", "blue", "dev"),
			missing, dep("unrelated", "6", "redder", "blue", "prod"))
		change := func(event string, item object, rv, want string) {
			t.Helper()
			stream.sendEvent(event, item)
			live := indexedPerson("kai", rv, keys)
			a.get("kai").ok(live)
			a.patch("kai", rv, object{key: want}).ok(live)
		}
		change("MODIFIED", dep("other-stage", "7", "red", "blue", "prod"), "8", "3")
		change("MODIFIED", dep("both", "9", keys, "red", "prod"), "10", "2")
		change("DELETED", ownedItem("Deployment", "second", "11"), "12", "1")
		change("MODIFIED", dep("other-stage", "13", "elsewhere", "blue", "prod"), "14", "0")
		stopManager(a, syscall.SIGTERM, root, stream)
	})
	for _, mode := range []string{"watch-count", "cache-count"} {
		flag := strings.Replace(count, "watch-count", mode, 1)
		t.Run(mode+"-supplemental-fields", func(t *testing.T) {
			const filters = ",field:spec.placement.zones=zone/eu+1,team=blue,field:spec.phase=running"
			dep := func(name, rv, team, phase string, zones any) object {
				d := indexedDeployment(name, rv, "x")
				d["metadata"].(object)["labels"] = object{"team": team}
				d["spec"].(object)["phase"] = phase
				d["spec"].(object)["placement"] = object{"zones": zones}
				return d
			}
			zones := []any{nil, "other", "zone/eu+1", "zone/eu+1"}
			items := []object{
				dep("match", "1", "blue", "running", zones),
				dep("label", "2", "green", "running", zones),
				dep("phase", "3", "blue", "running-late", zones),
				dep("zone", "4", "blue", "running", "zone/eu+10"),
				dep("empty", "5", "blue", "running", nil),
			}
			var a *reconcileAPI
			var root, stream request
			if mode == "watch-count" {
				a, root, stream = load(t, filters, "x", "1", items...)
			} else {
				a = startRuntime(t, binary, "manager", valid+flag+filters, false)
				a.discover("/apis/lab.example/v1", groupDiscovery, people)
				a.discover("/apis/apps/v1", appsDiscovery, people)
				a.page("").ok(personList("root"))
				a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", items...))
				streams := a.ownedRequests(map[string]string{people: "root", deploymentPath: "deps"})
				root, stream = streams[people], streams[deploymentPath]
				p := indexedPerson("kai", "6", "x")
				root.sendEvent("ADDED", p)
				a.get("kai").ok(p)
				a.patch("kai", "6", object{key: "1"}).ok(p)
			}
			// The routing field and labels stay fixed. Only one supplemental
			// index changes on each update.
			change := func(item object, rv, want string) {
				t.Helper()
				stream.sendEvent("MODIFIED", item)
				live := indexedPerson("kai", rv, "x")
				a.get("kai").ok(live)
				a.patch("kai", rv, object{key: want}).ok(live)
			}
			change(dep("phase", "7", "blue", "running", zones), "8", "2")
			change(dep("zone", "9", "blue", "running", "zone/eu+1"), "10", "3")
			change(dep("match", "11", "blue", "running", []string{"other"}), "12", "2")
			stream.sendEvent("ERROR", exchange{}.reject(410).response)
			close(stream.done)
			a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "new",
				dep("phase", "13", "blue", "pending", zones), dep("zone", "14", "blue", "running", "other")))
			last := indexedPerson("kai", "15", "x")
			resumed := dynamicSynced(a, deploymentPath, "new", last)
			a.patch("kai", "15", object{key: "0"}).ok(last)
			stopManager(a, syscall.SIGTERM, root, resumed)
		})
		for name, filter := range map[string]string{
			"empty-field-value": ",field:spec.phase=",
			"routing-field":     ",field:spec.source.keys=x",
			"bad-field-path":    ",field:spec..phase=running",
			"duplicate-field":   ",field:spec.phase=running,team=blue,field:spec.phase=pending",
		} {
			t.Run(mode+"-invalid-"+name, func(t *testing.T) {
				startRuntime(t, binary, "manager", valid+flag+filter, false).finish(true)
			})
		}
	}
	t.Run("old-and-new-keys", func(t *testing.T) {
		keys := []string{"a", "b", "a"}
		a, root, stream := load(t, "", keys, "1", indexedDeployment("web", "1", keys))
		newKeys := []string{"c", "d", "c"}
		second := indexedPerson("alex", "3", newKeys)
		root.sendEvent("ADDED", second)
		a.patch("alex", "3", object{key: "0"}).ok(second)
		stream.sendEvent("MODIFIED", indexedDeployment("web", "4", newKeys))
		// One worker handles either root first. Multiple matching keys on
		// each side of the change must not generate duplicate live reads.
		want := map[string]string{"kai": "0", "alex": "1"}
		for len(want) > 0 {
			r := a.receive("GET", "old or new subscriber")
			name := strings.TrimPrefix(r.URL.Path, people+"/")
			n, ok := want[name]
			if !ok || r.Method != "GET" || r.URL.Path != people+"/"+name {
				t.Fatalf("unexpected %s %s", r.Method, r.URL)
			}
			a.checkRequest(r, nil)
			fields := keys
			if name == "alex" {
				fields = newKeys
			}
			live := indexedPerson(name, "5", fields)
			r.ok(live)
			a.patch(name, "5", object{key: n}).ok(live)
			delete(want, name)
		}
		// The tombstone carries no keys. Only the new subscriber is woken.
		stream.sendEvent("DELETED", ownedItem("Deployment", "web", "6"))
		live := indexedPerson("alex", "7", newKeys)
		a.get("alex").ok(live)
		a.patch("alex", "7", object{key: "0"}).ok(live)
		stopManager(a, syscall.SIGTERM, root, stream)
	})
	t.Run("atomic-rebind-and-eviction", func(t *testing.T) {
		a, root, stream := load(t, "", "a", "1", indexedDeployment("one", "1", "a"))
		stream.sendEvent("ADDED", indexedDeployment("other", "3", "b"))
		close(stream.done)
		stream = a.ownedRequests(map[string]string{deploymentPath: "3"})[deploymentPath]
		move := indexedPerson("kai", "4", "b")
		root.sendEvent("MODIFIED", move)
		a.patch("kai", "4", object{key: "1"}).ok(move)
		stream.sendEvent("MODIFIED", indexedDeployment("one", "5", "a"))
		close(stream.done)
		stream = a.ownedRequests(map[string]string{deploymentPath: "5"})[deploymentPath]
		stream.sendEvent("ADDED", indexedDeployment("third", "6", "b"))
		live := indexedPerson("kai", "7", "b")
		a.get("kai").ok(live)
		a.patch("kai", "7", object{key: "2"}).ok(live)
		clear := indexedPerson("kai", "8", "")
		root.sendEvent("MODIFIED", clear)
		a.patch("kai", "8", object{key: "0"}).ok(clear)
		disconnected(t, stream)
		root.sendEvent("MODIFIED", indexedPerson("kai", "9", "b"))
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "fresh"))
		last := indexedPerson("kai", "10", "b")
		resumed := dynamicSynced(a, deploymentPath, "fresh", last)
		a.patch("kai", "10", object{key: "0"}).ok(last)
		stopManager(a, syscall.SIGTERM, root, resumed)
	})
	t.Run("relist-rebuilds-index", func(t *testing.T) {
		a, root, stream := load(t, "", "x", "2", indexedDeployment("removed", "1", "x"), indexedDeployment("moved", "2", "x"))
		stream.sendEvent("ERROR", exchange{}.reject(410).response)
		close(stream.done)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "new", indexedDeployment("moved", "3", "y"), indexedDeployment("added", "4", "x")))
		live := indexedPerson("kai", "5", "x")
		resumed := dynamicSynced(a, deploymentPath, "new", live)
		a.patch("kai", "5", object{key: "1"}).ok(live)
		resumed.sendEvent("DELETED", ownedItem("Deployment", "added", "6"))
		last := indexedPerson("kai", "7", "x")
		a.get("kai").ok(last)
		a.patch("kai", "7", object{key: "0"}).ok(last)
		stopManager(a, syscall.SIGTERM, root, resumed)
	})
	t.Run("uid-pinned-and-live-keys", func(t *testing.T) {
		a, root := startDynamic(t, binary, count)
		root.sendEvent("ADDED", indexedPerson("kai", "1", "a"))
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", indexedDeployment("one", "2", "a")))
		swapped := indexedPerson("kai", "3", "a")
		swapped["metadata"].(object)["uid"] = "replacement"
		stream := dynamicSynced(a, deploymentPath, "deps", swapped)
		stream.sendEvent("ADDED", indexedDeployment("two", "4", "a"))
		live := indexedPerson("kai", "5", "b")
		a.get("kai").ok(live)
		a.patch("kai", "5", object{key: "0"}).ok(live)
		stream.sendEvent("ADDED", indexedDeployment("three", "6", "b"))
		last := indexedPerson("kai", "7", "b")
		a.get("kai").ok(last)
		a.patch("kai", "7", object{key: "1"}).ok(last)
		stopManager(a, syscall.SIGTERM, root, stream)
	})
	t.Run("cluster-source", func(t *testing.T) {
		a, root := startDynamic(t, binary, " --watch-count=dev-sync,v1,Namespace,metadata.name,spec.binding.keys")
		root.sendEvent("ADDED", indexedPerson("kai", "1", "site"))
		a.discover("/api/v1", coreDiscovery, people)
		a.failed("dev-sync")
		disconnected(t, root)
	})
	for name, flags := range map[string]string{
		"missing-share":    devController + informerFlags + count,
		"missing-watch":    devController + " --share-informers --cache" + count,
		"missing-cache":    devController + " --share-informers --watch" + count,
		"unknown":          ownerController + sharedFlags + count,
		"cluster-root":     clusterController + sharedFlags + " --watch-count=cluster-sync,v1,ConfigMap,metadata.name,spec.name",
		"root-source":      valid + " --watch-count=dev-sync,lab.example/v1,Person,spec.name,spec.message",
		"duplicate":        valid + count + count,
		"with-value":       valid + count + " --cache-value=dev-sync,v1,ConfigMap,spec.name,data.value",
		"with-count":       valid + " --cache-count=dev-sync,v1,ConfigMap,metadata.name,spec.name" + count,
		"with-watch-value": valid + watchValueFlag + count,
		"with-map":         valid + count + mapDeployment,
		"with-owns":        valid + " " + ownsDeployment + count,
		"short":            valid + " --watch-count=dev-sync,apps/v1,Deployment,spec.name",
		"root-path":        valid + " --watch-count=dev-sync,apps/v1,Deployment,spec.name,spec..name",
		"event-path":       valid + " --watch-count=dev-sync,apps/v1,Deployment,spec[key],spec.name",
		"duplicate-label":  valid + count + ",team=blue,team=green",
		"missing-equals":   valid + count + ",team",
		"missing-key":      valid + count + ",=prod",
		"bad-prefix":       valid + count + ",Bad_Prefix/team=dev",
		"bad-key":          valid + count + ",a/b/c=dev",
		"bad-value":        valid + count + ",team=blue!",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", flags, false).finish(true) })
	}
}
