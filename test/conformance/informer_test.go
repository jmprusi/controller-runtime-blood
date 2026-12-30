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

const (
	informerFlags = " --watch --cache"
	sharedFlags   = informerFlags + " --share-informers"
	mapConfigs    = " --map=dev-sync,v1,ConfigMap,metadata.name,spec.configName"
	mapDeployment = " --map=dev-sync,apps/v1,Deployment,spec.source.keys,spec.binding.keys"
	configsPath   = "/api/v1/namespaces/dev/configmaps"
)

func indexedPerson(name, rv string, keys any) object {
	p := ownerRoot(name)
	p["metadata"].(object)["resourceVersion"] = rv
	p["spec"].(object)["binding"] = object{"keys": keys}
	return p
}

func indexedDeployment(name, rv string, keys any) object {
	d := ownedItem("Deployment", name, rv)
	d["spec"] = object{"source": object{"keys": keys}}
	return d
}

func indexedConfig(name, rv string) object {
	return object{"apiVersion": "v1", "kind": "ConfigMap", "metadata": object{"name": name, "namespace": "dev", "uid": "uid-" + name, "resourceVersion": rv}}
}

// Sources can share a path and still require separate streams. Distinct test
// cursors let the fixture check the selector on each stream in either order.
type watchScope struct {
	path     string
	filtered bool
}

func (a *reconcileAPI) scopedWatches(want map[string]watchScope) map[string]request {
	a.t.Helper()
	streams := map[string]request{}
	for len(streams) < len(want) {
		r := a.receive("GET", "informer watch")
		rv := r.URL.Query().Get("resourceVersion")
		scope, ok := want[rv]
		if !ok || streams[rv].Request != nil || r.Method != "GET" || r.URL.Path != scope.path {
			a.t.Fatalf("unexpected stream %s %s", r.Method, r.URL)
		}
		query := url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {rv}}
		if scope.filtered {
			query.Set("labelSelector", label+"=true")
		}
		a.checkRequest(r, query)
		r.ResponseWriter.(http.Flusher).Flush()
		streams[rv] = r
	}
	return streams
}

func TestManagerInformer(t *testing.T) {
	binary := clientBinary(t)
	const discovery = "/apis/lab.example/v1"
	manager := func(t *testing.T, flags string) *reconcileAPI {
		return startRuntime(t, binary, "manager", flags, false)
	}
	mapped := func(t *testing.T, roots ...object) *reconcileAPI {
		a := manager(t, devController+informerFlags+mapDeployment)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.page("").ok(personList("root", roots...))
		return a
	}
	initial := func(a *reconcileAPI, items ...object) {
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "source", items...))
	}
	watches := func(a *reconcileAPI) (request, request) {
		streams := a.ownedRequests(map[string]string{people: "root", deploymentPath: "source"})
		return streams[people], streams[deploymentPath]
	}
	t.Run("shared-root", func(t *testing.T) {
		a := manager(t, devController+" "+ownerController+sharedFlags)
		for range 2 {
			a.discover(discovery, groupDiscovery, people)
		}
		a.page("").ok(personList("1"))
		stream := a.watch("1")
		repairBoth := func(stream request, rv string) {
			p := personObject("kai", rv, object{"message": "hi", "owner": "team"}, nil)
			stream.sendEvent("ADDED", p)
			// A shared snapshot must still feed two independent policies.
			expected := map[string]string{key: "hi", ownerKey: "team"}
			for range 2 {
				r := a.expect("PATCH", people+"/kai", nil)
				body := readPatch(t, r.Request)
				for k, v := range expected {
					if reflect.DeepEqual(body, object{"metadata": object{"resourceVersion": rv, "annotations": object{k: v}}}) {
						delete(expected, k)
						break
					}
				}
				r.ok(p)
			}
			if len(expected) != 0 {
				t.Fatalf("missing independent patches %v", expected)
			}
		}
		repairBoth(stream, "2")
		stream.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"resourceVersion": "cursor+/="}})
		close(stream.done)
		a.watch("cursor+/=").reject(410)
		a.page("").ok(personList("5"))
		resumed := a.watch("5")
		repairBoth(resumed, "6")
		stopManager(a, syscall.SIGTERM, resumed)
	})
	t.Run("selector-boundary", func(t *testing.T) {
		a := manager(t, devController+mapConfigs+" --controller=configs,v1,ConfigMap,dev,message"+sharedFlags)
		a.discover(discovery, groupDiscovery, people)
		for range 2 {
			a.discover("/api/v1", coreDiscovery, people)
		}
		root := ownerRoot("alex")
		root["spec"].(object)["configName"] = "site"
		a.page("").ok(personList("root", root))
		a.expect("GET", configsPath, nil).ok(snapshot("unfiltered").response)
		b := *a
		b.root = configsPath
		b.page("").ok(snapshot("filtered").response)
		streams := a.scopedWatches(map[string]watchScope{"root": {people, true}, "unfiltered": {configsPath, false}, "filtered": {configsPath, true}})
		streams["unfiltered"].sendEvent("ADDED", indexedConfig("site", "4"))
		a.get("alex").ok(root)
		cm := configMap("other", "5", "config", nil)
		cm["metadata"].(object)["namespace"] = "dev"
		streams["filtered"].sendEvent("ADDED", cm)
		b.patch("other", "5", object{key: "config"}).ok(cm)
		stopManager(a, syscall.SIGTERM, streams["root"], streams["unfiltered"], streams["filtered"])
	})
	t.Run("namespace-boundary", func(t *testing.T) {
		a := manager(t, devController+" "+prodController+sharedFlags)
		for range 2 {
			a.discover(discovery, groupDiscovery, people)
		}
		b := *a
		b.root = prodPeople
		a.page("").ok(personList("dev"))
		b.page("").ok(personList("prod"))
		streams := a.scopedWatches(map[string]watchScope{"dev": {people, true}, "prod": {prodPeople, true}})
		p := personObject("kai", "4", object{"message": "prod"}, nil)
		p["metadata"].(object)["namespace"] = "prod"
		streams["prod"].sendEvent("ADDED", p)
		b.patch("kai", "4", object{key: "prod"}).ok(p)
		stopManager(a, syscall.SIGTERM, streams["dev"], streams["prod"])
	})
	t.Run("shared-owned-and-mapped", func(t *testing.T) {
		a := manager(t, ownedManager+" "+ownerController+" --share-informers --map=owners,apps/v1,Deployment,metadata.name,spec.configName")
		for range 2 {
			a.discover(discovery, groupDiscovery, people)
			a.discover("/apis/apps/v1", appsDiscovery, people)
		}
		alex, blair := ownerRoot("alex"), ownerRoot("blair")
		blair["spec"].(object)["configName"] = "site"
		a.page("").ok(personList("root", alex, blair))
		initial(a)
		root, stream := watches(a)
		stream.sendEvent("ADDED", ownedItem("Deployment", "site", "1", controllerRef(alex)))
		a.ownedRequests(nil, alex, blair)
		close(stream.done)
		again := a.ownedRequests(map[string]string{deploymentPath: "1"})[deploymentPath]
		again.sendEvent("ERROR", exchange{}.reject(410).response)
		close(again.done)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "empty"))
		// The single relist removes the object from both subscribers' indexes.
		last := a.ownedRequests(map[string]string{deploymentPath: "empty"}, alex, blair)
		stopManager(a, syscall.SIGTERM, root, last[deploymentPath])
	})
	t.Run("field-union", func(t *testing.T) {
		alex := indexedPerson("alex", "1", []any{"a", "a", "b", ""})
		blair := indexedPerson("blair", "2", "b")
		casey := indexedPerson("casey", "3", []any{"c", nil, 3})
		a := mapped(t, alex, blair, casey)
		initial(a, indexedDeployment("web", "1", []any{"a", "a", "", false}))
		a.get("alex").ok(alex)
		root, stream := watches(a)
		stream.sendEvent("MODIFIED", indexedDeployment("web", "2", []any{"b", "c", "c"}))
		a.ownedRequests(nil, alex, blair, casey)
		stream.sendEvent("MODIFIED", indexedDeployment("web", "3", "c"))
		a.ownedRequests(nil, alex, blair, casey)
		stream.sendEvent("DELETED", ownedItem("Deployment", "web", "4"))
		a.get("casey").ok(casey)
		stopManager(a, syscall.SIGTERM, root, stream)
	})
	t.Run("root-index", func(t *testing.T) {
		a := mapped(t)
		initial(a, indexedDeployment("one", "1", "a"), indexedDeployment("two", "2", "b"))
		root, stream := watches(a)
		alex := indexedPerson("alex", "3", "a")
		root.sendEvent("ADDED", alex)
		a.get("alex").ok(alex)
		moved := indexedPerson("alex", "4", "b")
		root.sendEvent("MODIFIED", moved)
		a.get("alex").ok(moved)
		// The old key is no longer indexed. Closing the source provides a
		// cursor barrier before a matching update on the new key.
		stream.sendEvent("MODIFIED", indexedDeployment("one", "5", "a"))
		close(stream.done)
		resumed := a.ownedRequests(map[string]string{deploymentPath: "5"})[deploymentPath]
		resumed.sendEvent("MODIFIED", indexedDeployment("two", "6", "b"))
		a.get("alex").ok(moved)
		stopManager(a, syscall.SIGTERM, root, resumed)
	})
	t.Run("ignore-unusable-keys", func(t *testing.T) {
		off, missing, terminating := indexedPerson("off", "1", "a"), indexedPerson("missing", "2", "a"), indexedPerson("terminating", "3", "a")
		delete(off["metadata"].(object), "labels")
		delete(missing["metadata"].(object), "uid")
		terminating["metadata"].(object)["deletionTimestamp"] = "2025-01-02T03:04:05Z"
		a := mapped(t, off, missing, terminating, indexedPerson("empty", "4", ""), indexedPerson("numeric", "5", 3), ownerRoot("absent"))
		initial(a, indexedDeployment("one", "1", []any{"a", "", 3, nil}), indexedDeployment("two", "2", object{"a": "a"}), ownedItem("Deployment", "none", "3"))
		root, stream := watches(a)
		stopManager(a, syscall.SIGTERM, root, stream)
	})
	t.Run("mapped-uid-and-repair", func(t *testing.T) {
		alex := indexedPerson("alex", "1", "a")
		a := mapped(t, alex)
		initial(a)
		root, stream := watches(a)
		stream.sendEvent("ADDED", indexedDeployment("web", "2", "a"))
		swapped := personObject("alex", "3", object{"message": "skip"}, nil)
		swapped["metadata"].(object)["uid"] = "replacement"
		a.get("alex").ok(swapped)
		stream.sendEvent("MODIFIED", indexedDeployment("web", "4", "a"))
		live := indexedPerson("alex", "5", "a")
		live["spec"].(object)["message"] = "repair"
		a.get("alex").ok(live)
		a.patch("alex", "5", object{key: "repair"}).ok(live)
		stopManager(a, syscall.SIGTERM, root, stream)
	})
	t.Run("mapped-relist", func(t *testing.T) {
		alex, blair, casey := indexedPerson("alex", "1", "a"), indexedPerson("blair", "2", "b"), indexedPerson("casey", "3", "c")
		a := mapped(t, alex, blair, casey)
		unchanged := indexedDeployment("stable", "1", "a")
		initial(a, unchanged, indexedDeployment("removed", "2", "b"))
		a.ownedRequests(nil, alex, blair)
		root, stream := watches(a)
		stream.sendEvent("ERROR", exchange{}.reject(410).response)
		close(stream.done)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "fresh", unchanged, indexedDeployment("added", "3", "c")))
		resumed := a.ownedRequests(map[string]string{deploymentPath: "fresh"}, blair, casey)[deploymentPath]
		resumed.sendEvent("MODIFIED", unchanged)
		close(resumed.done)
		last := a.ownedRequests(map[string]string{deploymentPath: "1"})[deploymentPath]
		stopManager(a, syscall.SIGTERM, root, last)
	})
	t.Run("combined-order", func(t *testing.T) {
		// --map can occur before --owns, but is never part of the owner chain.
		a := manager(t, devController+informerFlags+mapConfigs+" "+ownsDeployment+" --map=dev-sync,apps/v1,ReplicaSet,metadata.name,spec.configName")
		a.discover(discovery, groupDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		alex := ownerRoot("alex")
		alex["spec"].(object)["configName"] = "site"
		a.page("").ok(personList("root", alex))
		initial(a)
		a.expect("GET", configsPath, nil).ok(snapshot("config").response)
		a.expect("GET", replicaSetPath, nil).ok(ownedList("ReplicaSet", "rs"))
		streams := a.ownedRequests(map[string]string{people: "root", deploymentPath: "source", configsPath: "config", replicaSetPath: "rs"})
		streams[configsPath].sendEvent("ADDED", indexedConfig("site", "4"))
		a.get("alex").ok(alex)
		streams[replicaSetPath].sendEvent("ADDED", ownedItem("ReplicaSet", "site", "5"))
		a.get("alex").ok(alex)
		streams[deploymentPath].sendEvent("ADDED", ownedItem("Deployment", "dep", "6", controllerRef(alex)))
		a.get("alex").ok(alex)
		stopManager(a, syscall.SIGTERM, streams[people], streams[deploymentPath], streams[configsPath], streams[replicaSetPath])
	})
	t.Run("cluster-source", func(t *testing.T) {
		a := manager(t, devController+informerFlags+" --map=dev-sync,v1,Namespace,metadata.name,spec.configName")
		a.discover(discovery, groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		a.failed("dev-sync")
	})
	valid := devController + informerFlags
	var excessive strings.Builder
	excessive.WriteString(ownedManager)
	for i := 0; i < 63; i++ {
		fmt.Fprintf(&excessive, " --map=dev-sync,apps/v1,Other%d,metadata.name,spec.configName", i)
	}
	for name, flags := range map[string]string{
		"missing-watch":       devController + " --cache" + mapConfigs,
		"missing-cache":       devController + " --watch" + mapConfigs,
		"share-without-watch": devController + " --cache --share-informers",
		"share-without-cache": devController + " --watch --share-informers",
		"share-duplicate":     valid + " --share-informers --share-informers",
		"share-assigned":      valid + " --share-informers=true",
		"unknown":             valid + " --map=missing,v1,ConfigMap,metadata.name,spec.configName",
		"cluster-root":        clusterController + informerFlags + " --map=cluster-sync,v1,ConfigMap,metadata.name,spec.configName",
		"duplicate-root":      valid + " --map=dev-sync,lab.example/v1,Person,metadata.name,spec.configName",
		"duplicate-map":       valid + mapConfigs + " --map=dev-sync,v1,ConfigMap,metadata.uid,spec.configUID",
		"duplicate-owned":     ownedManager + mapDeployment,
		"too-many":            excessive.String(),
		"malformed":           valid + " --map=dev-sync,v1,ConfigMap,metadata.name",
		"empty-field":         valid + " --map=dev-sync,v1,ConfigMap,,spec.configName",
		"empty-segment":       valid + " --map=dev-sync,v1,ConfigMap,metadata..name,spec.configName",
		"trailing-dot":        valid + " --map=dev-sync,v1,ConfigMap,metadata.name,spec.",
		"array-index":         valid + " --map=dev-sync,v1,ConfigMap,metadata.name,spec.keys[0]",
		"slash":               valid + " --map=dev-sync,v1,ConfigMap,metadata/name,spec.configName",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { manager(t, flags).finish(true) })
	}
}
