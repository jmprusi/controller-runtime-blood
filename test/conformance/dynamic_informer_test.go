package conformance

import (
	"io"
	"net/http"
	"net/url"
	"syscall"
	"testing"
)

const watchValueFlag = " --watch-value=dev-sync,v1,ConfigMap,spec.binding.keys,data.value"

func startDynamic(t *testing.T, binary, flags string, items ...object) (*reconcileAPI, request) {
	t.Helper()
	a := startRuntime(t, binary, "manager", devController+sharedFlags+flags, false)
	a.discover("/apis/lab.example/v1", groupDiscovery, people)
	a.page("").ok(personList("root", items...))
	return a, a.watch("root")
}

func dynamicConfig(name, rv, value string) object {
	obj := indexedConfig(name, rv)
	obj["data"] = object{"value": value}
	return obj
}

// Initial sync and relist both wake the root and start a watch. Accept
// either order before the live response can produce a PATCH.
func dynamicSynced(a *reconcileAPI, path, rv string, live object) request {
	a.t.Helper()
	return dynamicSyncedAt(a, people+"/kai", path, rv, live)
}

func dynamicSyncedAt(a *reconcileAPI, item, path, rv string, live object) request {
	a.t.Helper()
	return dynamicSyncedWithBookmarks(a, item, path, rv, live, true)
}

func dynamicSyncedWithBookmarks(a *reconcileAPI, item, path, rv string, live object, enabled bool) request {
	a.t.Helper()
	read, stream := a.receive("GET", "root or secondary watch"), a.receive("GET", "root or secondary watch")
	if read.URL.Path == path {
		read, stream = stream, read
	}
	if read.Method != "GET" || read.URL.Path != item || stream.Method != "GET" || stream.URL.Path != path {
		a.t.Fatalf("unexpected requests %s %s and %s %s", read.Method, read.URL, stream.Method, stream.URL)
	}
	a.checkRequest(read, nil)
	q := url.Values{"watch": {"true"}, "resourceVersion": {rv}}
	if enabled {
		q.Set("allowWatchBookmarks", "true")
	}
	a.checkRequest(stream, q)
	stream.ResponseWriter.(http.Flusher).Flush()
	read.ok(live)
	return stream
}

func loadedDynamic(t *testing.T, binary string, keys any, extras ...object) (*reconcileAPI, request, request) {
	t.Helper()
	a, root := startDynamic(t, binary, watchValueFlag)
	root.sendEvent("ADDED", indexedPerson("kai", "1", keys))
	a.discover("/api/v1", coreDiscovery, people)
	items := append([]object{dynamicConfig("site", "2", "primary")}, extras...)
	a.expect("GET", configsPath, nil).ok(snapshot("first", items...).response)
	live := indexedPerson("kai", "3", keys)
	stream := dynamicSynced(a, configsPath, "first", live)
	a.patch("kai", "3", object{key: "primary"}).ok(live)
	return a, root, stream
}

// The first reference after eviction must discover and list again. A new
// value and cursor distinguish this from resuming the cancelled watch.
func freshDynamic(a *reconcileAPI, root request, name, uid string) {
	a.t.Helper()
	a.discover("/api/v1", coreDiscovery, people)
	a.expect("GET", configsPath, nil).ok(snapshot("fresh", dynamicConfig(name, "21", "reloaded")).response)
	live := indexedPerson("kai", "22", name)
	live["metadata"].(object)["uid"] = uid
	stream := dynamicSynced(a, configsPath, "fresh", live)
	a.patch("kai", "22", object{key: "reloaded"}).ok(live)
	stopManager(a, syscall.SIGTERM, root, stream)
}

func TestManagerDynamicInformer(t *testing.T) {
	binary := clientBinary(t)
	const (
		dynamic = watchValueFlag
		valid   = devController + sharedFlags
	)
	manager := func(t *testing.T, flags string) *reconcileAPI {
		return startRuntime(t, binary, "manager", flags, false)
	}
	t.Run("initial-root-and-owner-policy", func(t *testing.T) {
		a := manager(t, ownerController+sharedFlags+" --watch-value=owners,apps/v1,Deployment,spec.binding.keys,spec.source.keys")
		a.discover("/apis/lab.example/v1", groupDiscovery, people)
		p := indexedPerson("kai", "1", "site")
		a.page("").ok(personList("root", p))
		// Root streaming and on-demand discovery can start in either order.
		discovery, root := a.receive("GET", "discovery or watch"), a.receive("GET", "discovery or watch")
		if discovery.URL.Path == people {
			root, discovery = discovery, root
		}
		if discovery.Method != "GET" || discovery.URL.Path != "/apis/apps/v1" || root.Method != "GET" || root.URL.Path != people {
			t.Fatalf("unexpected requests %s %s and %s %s", discovery.Method, discovery.URL, root.Method, root.URL)
		}
		a.checkRequest(discovery, nil)
		a.checkRequest(root, url.Values{"labelSelector": {label + "=true"}, "watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {"root"}})
		root.ResponseWriter.(http.Flusher).Flush()
		io.WriteString(discovery.ResponseWriter, appsDiscovery)
		close(discovery.done)
		item := indexedDeployment("site", "2", []any{"", nil, "zulu", "alpha"})
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", item))
		live := indexedPerson("kai", "3", "site")
		stream := dynamicSynced(a, deploymentPath, "deps", live)
		a.patch("kai", "3", object{ownerKey: "zulu"}).ok(live)
		stopManager(a, syscall.SIGTERM, root, stream)
	})
	t.Run("lazy-start-and-miss", func(t *testing.T) {
		off, deleting, missing := indexedPerson("off", "1", "site"), indexedPerson("deleting", "2", "site"), indexedPerson("missing", "3", "site")
		delete(off["metadata"].(object), "labels")
		deleting["metadata"].(object)["deletionTimestamp"] = "2025-01-02T03:04:05Z"
		delete(missing["metadata"].(object), "uid")
		a, root := startDynamic(t, binary, dynamic, off, deleting, missing)
		empty := indexedPerson("kai", "4", []any{"", nil, 3})
		root.sendEvent("ADDED", empty)
		a.patch("kai", "4", nil).ok(empty)
		root.sendEvent("MODIFIED", indexedPerson("kai", "5", "absent"))
		discovery := a.expect("GET", "/api/v1", nil)
		// The first reconcile must yield the sole worker even while
		// discovery is pending, without treating an unsynced store as empty.
		other := ownerRoot("unbound")
		root.sendEvent("ADDED", other)
		a.patch("unbound", "1", nil).ok(other)
		io.WriteString(discovery.ResponseWriter, coreDiscovery)
		close(discovery.done)
		page := snapshot("first", dynamicConfig("other", "6", "irrelevant")).response
		page["metadata"].(object)["continue"] = "page+/="
		a.expect("GET", configsPath, nil).ok(page)
		a.expect("GET", configsPath, url.Values{"continue": {"page+/="}}).ok(snapshot("first").response)
		live := indexedPerson("kai", "7", "absent")
		stream := dynamicSynced(a, configsPath, "first", live)
		a.patch("kai", "7", nil).ok(live)
		stream.sendEvent("ADDED", dynamicConfig("absent", "8", "now present"))
		current := indexedPerson("kai", "9", "absent")
		a.get("kai").ok(current)
		a.patch("kai", "9", object{key: "now present"}).ok(current)
		stopManager(a, syscall.SIGTERM, root, stream)
	})
	t.Run("rebind-update-and-delete", func(t *testing.T) {
		a, root, stream := loadedDynamic(t, binary, []any{"", nil, "site", "backup"}, dynamicConfig("backup", "4", "old"))
		// Only the first usable key is subscribed. A clean reconnect is
		// a cursor barrier for this unobserved, but still cached, change.
		stream.sendEvent("MODIFIED", dynamicConfig("backup", "5", "new"))
		close(stream.done)
		stream = a.ownedRequests(map[string]string{configsPath: "5"})[configsPath]
		move := indexedPerson("kai", "6", "backup")
		root.sendEvent("MODIFIED", move)
		a.patch("kai", "6", object{key: "new"}).ok(move)
		stream.sendEvent("MODIFIED", dynamicConfig("site", "7", "stale"))
		close(stream.done)
		stream = a.ownedRequests(map[string]string{configsPath: "7"})[configsPath]
		stream.sendEvent("MODIFIED", dynamicConfig("backup", "8", "changed"))
		live := indexedPerson("kai", "9", "backup")
		a.get("kai").ok(live)
		a.patch("kai", "9", object{key: "changed"}).ok(live)
		stream.sendEvent("DELETED", indexedConfig("backup", "10"))
		last := indexedPerson("kai", "11", "backup")
		a.get("kai").ok(last)
		a.patch("kai", "11", nil).ok(last)
		unbound := indexedPerson("kai", "12", "")
		root.sendEvent("MODIFIED", unbound)
		a.patch("kai", "12", nil).ok(unbound)
		disconnected(t, stream)
		root.sendEvent("MODIFIED", indexedPerson("kai", "13", "backup"))
		freshDynamic(a, root, "backup", "person-kai")
	})
	t.Run("uid-pinned-and-missing-target", func(t *testing.T) {
		a, root, stream := loadedDynamic(t, binary, "site")
		stream.sendEvent("MODIFIED", dynamicConfig("site", "4", "changed"))
		swapped := indexedPerson("kai", "5", "site")
		swapped["metadata"].(object)["uid"] = "replacement"
		a.get("kai").ok(swapped)
		move := indexedPerson("kai", "6", "unknown")
		root.sendEvent("MODIFIED", move)
		a.patch("kai", "6", nil).ok(move)
		stream.sendEvent("ADDED", dynamicConfig("unknown", "7", "found"))
		live := indexedPerson("kai", "8", "unknown")
		a.get("kai").ok(live)
		a.patch("kai", "8", object{key: "found"}).ok(live)
		stopManager(a, syscall.SIGTERM, root, stream)
	})
	t.Run("expired-replaces-cache", func(t *testing.T) {
		a, root, stream := loadedDynamic(t, binary, "site")
		stream.sendEvent("ERROR", exchange{}.reject(410).response)
		close(stream.done)
		a.expect("GET", configsPath, nil).ok(snapshot("new", dynamicConfig("other", "4", "fresh")).response)
		live := indexedPerson("kai", "5", "site")
		resumed := dynamicSynced(a, configsPath, "new", live)
		a.patch("kai", "5", nil).ok(live)
		moved := indexedPerson("kai", "6", "other")
		root.sendEvent("MODIFIED", moved)
		a.patch("kai", "6", object{key: "fresh"}).ok(moved)
		stopManager(a, syscall.SIGTERM, root, resumed)
	})
	t.Run("relist-wakes-all-subscribers", func(t *testing.T) {
		a, root, stream := loadedDynamic(t, binary, "site")
		second := indexedPerson("alex", "4", "site")
		root.sendEvent("ADDED", second)
		a.patch("alex", "4", object{key: "primary"}).ok(second)
		miss := indexedPerson("sam", "5", "absent")
		root.sendEvent("ADDED", miss)
		a.patch("sam", "5", nil).ok(miss)
		// Neither the existing ConfigMap nor the missing name changed.
		stream.sendEvent("ERROR", exchange{}.reject(410).response)
		close(stream.done)
		a.expect("GET", configsPath, nil).ok(snapshot("new", dynamicConfig("site", "2", "primary")).response)
		first := indexedPerson("kai", "6", "site")
		for _, p := range []object{first, second} {
			p["metadata"].(object)["annotations"] = object{key: "primary"}
		}
		delete(miss["metadata"].(object), "annotations")
		resumed := a.ownedRequests(map[string]string{configsPath: "new"}, first, second, miss)[configsPath]
		stopManager(a, syscall.SIGTERM, root, resumed)
	})
	t.Run("root-deleted", func(t *testing.T) {
		a, root, stream := loadedDynamic(t, binary, "site")
		root.sendEvent("DELETED", indexedPerson("kai", "4", "site"))
		disconnected(t, stream)
		close(root.done)
		root = a.watch("4")
		again := indexedPerson("kai", "6", "site")
		again["metadata"].(object)["uid"] = "new"
		root.sendEvent("ADDED", again)
		freshDynamic(a, root, "site", "new")
	})
	for _, stage := range []string{"discovery", "list", "cluster-source", "watch"} {
		t.Run("fatal-"+stage, func(t *testing.T) {
			flags := dynamic
			if stage == "cluster-source" {
				flags = " --watch-value=dev-sync,v1,Namespace,spec.binding.keys,metadata.name"
			}
			a, root := startDynamic(t, binary, flags)
			root.sendEvent("ADDED", indexedPerson("kai", "1", "site"))
			if stage == "discovery" {
				a.expect("GET", "/api/v1", nil).reject(403)
			} else {
				a.discover("/api/v1", coreDiscovery, people)
				switch stage {
				case "list":
					a.expect("GET", configsPath, nil).reject(403)
				case "watch":
					a.expect("GET", configsPath, nil).ok(snapshot("first").response)
					live := indexedPerson("kai", "2", "site")
					delete(live["metadata"].(object), "annotations")
					stream := dynamicSynced(a, configsPath, "first", live)
					stream.sendEvent("ERROR", exchange{}.reject(403).response)
					close(stream.done)
				}
			}
			a.failed("dev-sync")
			disconnected(t, root)
		})
	}
	for name, flags := range map[string]string{
		"missing-share": devController + informerFlags + dynamic,
		"missing-watch": devController + " --share-informers --cache" + dynamic,
		"missing-cache": devController + " --share-informers --watch" + dynamic,
		"unknown":       ownerController + sharedFlags + dynamic,
		"cluster-root":  clusterController + sharedFlags + " --watch-value=cluster-sync,v1,ConfigMap,spec.name,data.value",
		"root-source":   valid + " --watch-value=dev-sync,lab.example/v1,Person,spec.name,spec.message",
		"duplicate":     valid + dynamic + dynamic,
		"with-value":    valid + dynamic + " --cache-value=dev-sync,apps/v1,Deployment,spec.name,metadata.uid",
		"with-count":    valid + " --cache-count=dev-sync,apps/v1,Deployment,metadata.name,spec.name" + dynamic,
		"with-map":      valid + dynamic + mapConfigs,
		"with-owns":     valid + " --owns=dev-sync,v1,ConfigMap" + dynamic,
		"short":         valid + " --watch-value=dev-sync,v1,ConfigMap,spec.name",
		"extra":         valid + dynamic + ",other",
		"root-path":     valid + " --watch-value=dev-sync,v1,ConfigMap,spec..name,data.value",
		"value-path":    valid + " --watch-value=dev-sync,v1,ConfigMap,spec.name,data[value]",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { manager(t, flags).finish(true) })
	}
}

func TestManagerDynamicInformerEviction(t *testing.T) {
	binary := clientBinary(t)
	for _, reason := range []string{"disabled", "terminating", "missing-uid"} {
		t.Run(reason, func(t *testing.T) {
			a, root, stream := loadedDynamic(t, binary, "site")
			p := indexedPerson("kai", "4", "site")
			meta := p["metadata"].(object)
			switch reason {
			case "disabled":
				delete(meta, "labels")
			case "terminating":
				meta["deletionTimestamp"] = "2025-01-02T03:04:05Z"
			case "missing-uid":
				delete(meta, "uid")
			}
			root.sendEvent("MODIFIED", p)
			disconnected(t, stream)
			root.sendEvent("MODIFIED", indexedPerson("kai", "5", "site"))
			freshDynamic(a, root, "site", "person-kai")
		})
	}
	t.Run("replacement-uid", func(t *testing.T) {
		a, root, stream := loadedDynamic(t, binary, "site")
		// The same dependency name does not transfer the old UID's watch.
		replacement := indexedPerson("kai", "4", "site")
		replacement["metadata"].(object)["uid"] = "replacement"
		root.sendEvent("MODIFIED", replacement)
		disconnected(t, stream)
		freshDynamic(a, root, "site", "replacement")
	})
	t.Run("root-relist", func(t *testing.T) {
		a, root, stream := loadedDynamic(t, binary, "site")
		root.sendEvent("ERROR", exchange{}.reject(410).response)
		close(root.done)
		a.page("").ok(personList("empty"))
		root = a.watch("empty")
		disconnected(t, stream)
		root.sendEvent("ADDED", indexedPerson("kai", "5", "site"))
		freshDynamic(a, root, "site", "person-kai")
	})
	for _, stage := range []string{"discovery", "list"} {
		t.Run("cancel-pending-"+stage, func(t *testing.T) {
			a, root := startDynamic(t, binary, watchValueFlag)
			root.sendEvent("ADDED", indexedPerson("kai", "1", "site"))
			var held request
			if stage == "discovery" {
				held = a.expect("GET", "/api/v1", nil)
			} else {
				a.discover("/api/v1", coreDiscovery, people)
				held = a.expect("GET", configsPath, nil)
			}
			root.sendEvent("DELETED", indexedPerson("kai", "2", "site"))
			disconnected(t, held)
			// Leave the obsolete handler blocked while the next source starts.
			root.sendEvent("ADDED", indexedPerson("kai", "3", "site"))
			freshDynamic(a, root, "site", "person-kai")
		})
	}
	t.Run("last-of-two-subscribers", func(t *testing.T) {
		a, root, stream := loadedDynamic(t, binary, "site", dynamicConfig("backup", "4", "spare"))
		second := indexedPerson("alex", "5", "site")
		root.sendEvent("ADDED", second)
		a.patch("alex", "5", object{key: "primary"}).ok(second)
		root.sendEvent("DELETED", indexedPerson("kai", "6", "site"))
		close(root.done)
		root = a.watch("6")
		// Deleting one root must leave the other subscriber live, even
		// when it changes the last dependency from site to backup.
		stream.sendEvent("MODIFIED", dynamicConfig("site", "7", "updated"))
		live := indexedPerson("alex", "8", "site")
		a.get("alex").ok(live)
		a.patch("alex", "8", object{key: "updated"}).ok(live)
		move := indexedPerson("alex", "9", "backup")
		root.sendEvent("MODIFIED", move)
		a.patch("alex", "9", object{key: "spare"}).ok(move)
		stream.sendEvent("MODIFIED", dynamicConfig("backup", "10", "still live"))
		live = indexedPerson("alex", "11", "backup")
		a.get("alex").ok(live)
		a.patch("alex", "11", object{key: "still live"}).ok(live)
		root.sendEvent("DELETED", indexedPerson("alex", "12", "backup"))
		disconnected(t, stream)
		root.sendEvent("ADDED", indexedPerson("kai", "13", "site"))
		freshDynamic(a, root, "site", "person-kai")
	})
}
