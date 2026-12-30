package conformance

import (
	"strings"
	"syscall"
	"testing"
)

func TestManagerFieldPaths(t *testing.T) {
	binary := clientBinary(t)
	const (
		discovery = "/apis/lab.example/v1"
		refs      = "spec.containers[*].envFrom[*].configMapRef.name"
		value     = `metadata.annotations["lab.example/config.value"]`
		labelPath = `metadata.labels["lab.example/team"]`
	)
	root := func(rv string) object {
		p := ownerRoot("kai")
		p["metadata"].(object)["resourceVersion"] = rv
		p["metadata"].(object)["labels"].(object)["lab.example/team"] = "blue"
		p["spec"].(object)["containers"] = []any{
			nil, 3, object{"envFrom": "not-a-list"}, object{"envFrom": []any{nil, object{"configMapRef": object{"name": ""}}}},
			object{"envFrom": []any{object{"configMapRef": object{"name": "zulu"}}, object{"configMapRef": object{"name": "zulu"}}}},
			object{"envFrom": []object{{"configMapRef": object{"name": "alpha"}}}},
		}
		return p
	}
	config := func(name, rv, v string) object {
		cm := indexedConfig(name, rv)
		cm["metadata"].(object)["annotations"] = object{"lab.example/config.value": v, "other": "ignored"}
		return cm
	}
	for _, mode := range []string{"watch", "cache"} {
		t.Run(mode+"-value", func(t *testing.T) {
			flags := " --" + mode + "-value=dev-sync,v1,ConfigMap," + refs + "," + value
			a := startRuntime(t, binary, "manager", devController+sharedFlags+flags, false)
			a.discover(discovery, groupDiscovery, people)
			if mode == "cache" {
				a.discover("/api/v1", coreDiscovery, people)
			}
			a.page("").ok(personList("root"))
			p := root("1")
			var roots, stream request
			if mode == "watch" {
				roots = a.watch("root")
				roots.sendEvent("ADDED", p)
				a.discover("/api/v1", coreDiscovery, people)
			}
			a.expect("GET", configsPath, nil).ok(snapshot("config", config("alpha", "2", "second"), config("zulu", "3", "first")).response)
			if mode == "watch" {
				stream = dynamicSynced(a, configsPath, "config", p)
			} else {
				streams := a.ownedRequests(map[string]string{people: "root", configsPath: "config"})
				roots, stream = streams[people], streams[configsPath]
				roots.sendEvent("ADDED", p)
				a.get("kai").ok(p)
			}
			// Preserve encounter order through both array expansions.
			a.patch("kai", "1", object{key: "first"}).ok(p)
			stream.sendEvent("MODIFIED", config("zulu", "4", "updated"))
			latest := root("5")
			a.get("kai").ok(latest)
			a.patch("kai", "5", object{key: "updated"}).ok(latest)
			stopManager(a, syscall.SIGTERM, roots, stream)
		})
		t.Run(mode+"-count", func(t *testing.T) {
			flags := " --" + mode + "-count=dev-sync,apps/v1,Deployment,spec.matrix[*][*]," + labelPath + ",field:spec.containers[*].ports[*].name=https"
			if mode == "watch" {
				flags += ",slot:explicit:name=" + refs + ",match:spec.teams[*].id=" + labelPath
			}
			dep := func(name, rv, team, port string) object {
				p := indexedDeployment(name, rv, nil)
				p["spec"].(object)["matrix"] = []any{nil, "blue", []any{4, team, team}, object{"ignore": "blue"}}
				p["spec"].(object)["containers"] = []any{nil, object{"ports": []any{nil, object{"name": port}}}}
				return p
			}
			a := startRuntime(t, binary, "manager", devController+sharedFlags+flags, false)
			a.discover(discovery, groupDiscovery, people)
			if mode == "cache" {
				a.discover("/apis/apps/v1", appsDiscovery, people)
			}
			a.page("").ok(personList("root"))
			p := root("1")
			var roots, stream request
			if mode == "watch" {
				roots = a.watch("root")
				roots.sendEvent("ADDED", p)
				a.discover("/apis/apps/v1", appsDiscovery, people)
			}
			matched := dep("match", "4", "green", "https")
			matched["spec"].(object)["teams"] = []object{{"id": "blue"}}
			a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", dep("zulu", "1", "blue", "https"), dep("alpha", "2", "green", "https"), dep("other", "3", "blue", "http"), matched))
			want, next := "1", "2"
			if mode == "watch" {
				stream = dynamicSynced(a, deploymentPath, "deps", p)
				want, next = "3", "4"
			} else {
				streams := a.ownedRequests(map[string]string{people: "root", deploymentPath: "deps"})
				roots, stream = streams[people], streams[deploymentPath]
				roots.sendEvent("ADDED", p)
				a.get("kai").ok(p)
			}
			a.patch("kai", "1", object{key: want}).ok(p)
			stream.sendEvent("MODIFIED", dep("other", "5", "blue", "https"))
			latest := root("6")
			a.get("kai").ok(latest)
			a.patch("kai", "6", object{key: next}).ok(latest)
			stopManager(a, syscall.SIGTERM, roots, stream)
		})
	}
	for mode, flag := range map[string]string{"map": " --map=dev-sync,v1,ConfigMap,", "map-from": " --map-from=dev-sync,v1,ConfigMap,dev,"} {
		t.Run(mode, func(t *testing.T) {
			a := startRuntime(t, binary, "manager", devController+sharedFlags+flag+value+","+refs, false)
			a.discover(discovery, groupDiscovery, people)
			a.discover("/api/v1", coreDiscovery, people)
			a.page("").ok(personList("root", root("1")))
			a.expect("GET", configsPath, nil).ok(snapshot("config").response)
			streams := a.ownedRequests(map[string]string{people: "root", configsPath: "config"})
			stream := streams[configsPath]
			stream.sendEvent("ADDED", config("other", "2", "zulu"))
			a.get("kai").ok(root("1"))
			stream.sendEvent("MODIFIED", config("other", "3", "none"))
			a.get("kai").ok(root("1"))
			stopManager(a, syscall.SIGTERM, streams[people], stream)
		})
	}
	for name, path := range map[string]string{
		"empty-segment": "spec..containers", "trailing": "spec.containers[*].", "missing-base": "[*].name", "numeric": "spec.names[0]",
		"missing-star": "spec.names[]", "missing-close": "spec.names[*", "empty-key": `spec[""]`, "single-quotes": `spec['key']`,
		"escaped": `spec["a\u002eb"]`, "bad-prefix": `spec["Bad/key"]`, "extra-slash": `spec["a/b/c"]`,
		"wildcard-dot": "spec.[*].name", "joined": "spec.names[*]name", "bare-wildcard": "spec.*", "filter": "spec.a[?x]",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			flags := devController + sharedFlags + strings.Replace(watchValueFlag, "spec.binding.keys", path, 1)
			startRuntime(t, binary, "manager", flags, false).finish(true)
		})
	}
}
