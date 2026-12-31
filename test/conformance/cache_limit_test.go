package conformance

import (
	"net/url"
	"syscall"
	"testing"
)

func TestManagerCacheLimit(t *testing.T) {
	binary := clientBinary(t)
	const count = " --watch-collection-count=dev-sync,v1,ConfigMap"
	const cluster = " --watch-cluster-collection-count=dev-sync,v1,Namespace"
	const selector = " --cache-selector=dev-sync,team=blue,!retired"
	root := func(rv string) object {
		obj := ownerRoot("kai")
		obj["metadata"].(object)["resourceVersion"] = rv
		return obj
	}
	config := func(name, rv, team string) object {
		obj := indexedConfig(name, rv)
		obj["metadata"].(object)["labels"] = object{"team": team}
		return obj
	}
	t.Run("filter-before-limit-and-keep-full-watch", func(t *testing.T) {
		a, r := startDynamic(t, binary, count+",limit=2"+selector)
		r.sendEvent("ADDED", root("1"))
		a.discover("/api/v1", coreDiscovery, people)
		// The first two objects cannot satisfy the selector. The API feed
		// itself is uncapped and every continuation page must be ingested.
		retired := config("b", "3", "blue")
		retired["metadata"].(object)["labels"].(object)["retired"] = "true"
		first := snapshot("7", config("a", "2", "red"), retired, config("c", "4", "blue")).response
		first["metadata"].(object)["continue"] = "remaining+/="
		a.expect("GET", configsPath, nil).ok(first)
		a.expect("GET", configsPath, url.Values{"continue": {"remaining+/="}}).ok(snapshot("7", config("d", "5", "blue"), config("e", "6", "blue")).response)
		stream := dynamicSynced(a, configsPath, "7", root("8"))
		a.patch("kai", "8", object{key: "2"}).ok(root("8"))
		change := func(event, name, rv, version, want string) {
			t.Helper()
			// A fresh root read and repair form a barrier even when a
			// change outside the chosen prefix leaves the count unchanged.
			stream.sendEvent(event, config(name, rv, "blue"))
			p := root(version)
			a.get("kai").ok(p)
			a.patch("kai", version, object{key: want}).ok(p)
		}
		change("ADDED", "z", "9", "10", "2")
		change("DELETED", "c", "11", "12", "2")
		change("DELETED", "d", "13", "14", "2")
		change("DELETED", "e", "15", "16", "1")
		change("DELETED", "z", "17", "18", "0")
		stopManager(a, syscall.SIGTERM, r, stream)
	})
	for mode, limit := range map[string]string{"zero": "0", "maximum": "9223372036854775807"} {
		t.Run(mode, func(t *testing.T) {
			a, r := startDynamic(t, binary, count+",limit="+limit)
			r.sendEvent("ADDED", root("1"))
			a.discover("/api/v1", coreDiscovery, people)
			a.expect("GET", configsPath, nil).ok(snapshot("5", indexedConfig("a", "2"), indexedConfig("b", "3"), indexedConfig("c", "4")).response)
			stream := dynamicSynced(a, configsPath, "5", root("6"))
			a.patch("kai", "6", object{key: "3"}).ok(root("6"))
			stopManager(a, syscall.SIGTERM, r, stream)
		})
	}
	t.Run("cluster", func(t *testing.T) {
		a, r := startDynamic(t, binary, cluster+",limit=1"+selector)
		r.sendEvent("ADDED", root("1"))
		a.discover("/api/v1", coreDiscovery, people)
		ns := func(name, rv, team string) object {
			return object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": name, "resourceVersion": rv, "uid": "ns-" + name, "labels": object{"team": team}}}
		}
		a.expect("GET", namespaces, nil).ok(object{"apiVersion": "v1", "kind": "NamespaceList", "metadata": object{"resourceVersion": "5"}, "items": []object{ns("a", "2", "red"), ns("b", "3", "blue"), ns("c", "4", "blue")}})
		stream := dynamicSynced(a, namespaces, "5", root("6"))
		a.patch("kai", "6", object{key: "1"}).ok(root("6"))
		for _, step := range []struct{ name, rv, version, want string }{
			{"b", "7", "8", "1"},
			{"c", "9", "10", "0"},
		} {
			stream.sendEvent("DELETED", ns(step.name, step.rv, "blue"))
			a.get("kai").ok(root(step.version))
			a.patch("kai", step.version, object{key: step.want}).ok(root(step.version))
		}
		stopManager(a, syscall.SIGTERM, r, stream)
	})
	for scope, flag := range map[string]string{"namespaced": count, "cluster": cluster} {
		for name, suffix := range map[string]string{
			"empty": ",limit=", "no-value": ",limit", "signed": ",limit=+1", "negative": ",limit=-1", "fraction": ",limit=1.5",
			"hex": ",limit=0x2", "wrong-key": ",Limit=3", "overflow": ",limit=9223372036854775808", "extra": ",limit=1,unknown",
			"duplicate": ",limit=1,limit=2", "trailing": ",limit=2,",
		} {
			t.Run("invalid-"+scope+"-"+name, func(t *testing.T) {
				startRuntime(t, binary, "manager", devController+sharedFlags+flag+suffix, false).finish(true)
			})
		}
	}
}
