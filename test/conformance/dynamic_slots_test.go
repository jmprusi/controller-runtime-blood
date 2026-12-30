package conformance

import (
	"strings"
	"syscall"
	"testing"
)

func TestManagerDynamicInformerSlots(t *testing.T) {
	binary := clientBinary(t)
	const (
		count  = " --watch-count=dev-sync,apps/v1,Deployment,spec.source.keys,spec.binding.keys"
		routes = ",slot:default:name=spec.names,slot:by-team:spec.teams=spec.groups"
	)
	person := func(rv string, keys, names, teams any) object {
		p := indexedPerson("kai", rv, keys)
		p["spec"].(object)["names"] = names
		p["spec"].(object)["groups"] = teams
		return p
	}
	dep := func(name, rv string, keys, teams any) object {
		p := indexedDeployment(name, rv, keys)
		p["spec"].(object)["teams"] = teams
		return p
	}
	t.Run("transfer-subscriptions", func(t *testing.T) {
		a, root := startDynamic(t, binary, count+routes)
		p := person("1", "primary", nil, nil)
		root.sendEvent("ADDED", p)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps",
			dep("first", "1", "primary", nil), dep("named", "2", nil, nil), dep("team", "3", nil, "dev"),
			dep("overlap", "4", "primary", []string{"dev", "ops"})))
		stream := dynamicSynced(a, deploymentPath, "deps", p)
		a.patch("kai", "1", object{key: "2"}).ok(p)
		// Transfer every key from the unnamed slot to named slots in a
		// single root update. No cache miss or new LIST should intervene.
		rebind := func(p object, want string) {
			t.Helper()
			root.sendEvent("MODIFIED", p)
			a.patch("kai", p["metadata"].(object)["resourceVersion"].(string), object{key: want}).ok(p)
		}
		rebind(person("5", nil, []string{"named", "overlap"}, []string{"dev", "ops", "dev"}), "3")
		rebind(person("6", nil, nil, "dev"), "2")
		// Neither the dropped name nor the old primary field is still
		// subscribed. Resume from both changes before testing the survivor.
		stream.sendEvent("MODIFIED", dep("named", "7", nil, nil))
		stream.sendEvent("MODIFIED", dep("first", "8", "primary", nil))
		close(stream.done)
		stream = a.ownedRequests(map[string]string{deploymentPath: "8"})[deploymentPath]
		stream.sendEvent("MODIFIED", dep("team", "9", nil, "other"))
		live := person("10", nil, nil, "dev")
		a.get("kai").ok(live)
		a.patch("kai", "10", object{key: "1"}).ok(live)
		rebind(person("11", "primary", nil, nil), "2")
		rebind(person("12", nil, []any{"", nil}, nil), "0")
		disconnected(t, stream)
		stopManager(a, syscall.SIGTERM, root)
	})
	t.Run("named-only-and-relist", func(t *testing.T) {
		a, root := startDynamic(t, binary, count+routes+",slot:extra:spec.teams=spec.other,team=blue")
		p := person("1", nil, "pin", "dev")
		p["spec"].(object)["other"] = "ops"
		root.sendEvent("ADDED", p)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		match := func(name, rv string, teams any) object {
			d := dep(name, rv, nil, teams)
			d["metadata"].(object)["labels"] = object{"team": "blue"}
			return d
		}
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps",
			match("pin", "1", []string{"dev", "ops"}), match("other", "2", "ops"), dep("filtered", "3", nil, "dev")))
		stream := dynamicSynced(a, deploymentPath, "deps", p)
		a.patch("kai", "1", object{key: "2"}).ok(p)
		stream.sendEvent("ERROR", exchange{}.reject(410).response)
		close(stream.done)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "new", match("pin", "4", nil), match("dev", "5", "dev"), match("ops", "6", "ops")))
		p["metadata"].(object)["resourceVersion"] = "7"
		resumed := dynamicSynced(a, deploymentPath, "new", p)
		a.patch("kai", "7", object{key: "3"}).ok(p)
		stopManager(a, syscall.SIGTERM, root, resumed)
	})
	for name, route := range map[string]string{
		"empty": ":name=spec.x", "uppercase": "BAD:name=spec.x", "dots": "a.b:name=spec.x",
		"long": strings.Repeat("x", 64) + ":name=spec.x", "missing-clause": "a", "missing-path": "a:name=",
		"bad-event": "a:spec..names=spec.x", "bad-root": "a:name=spec..names", "extra-equals": "a:name=spec.x=y",
		"duplicate": "a:name=spec.names,slot:a:spec.teams=spec.groups", "field-collision": "a:spec.teams=spec.groups,field:spec.teams=x",
		"name-collision": "a:name=spec.names,field:metadata.name=pin",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", devController+sharedFlags+count+",slot:"+route, false).finish(true)
		})
	}
	t.Run("invalid-cache-count", func(t *testing.T) {
		startRuntime(t, binary, "manager", devController+sharedFlags+strings.Replace(count, "watch-count", "cache-count", 1)+routes, false).finish(true)
	})
}
