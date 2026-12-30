package conformance

import (
	"fmt"
	"strings"
	"syscall"
	"testing"
)

func TestManagerDynamicInformerFanout(t *testing.T) {
	binary := clientBinary(t)
	t.Run("in-flight-burst", func(t *testing.T) {
		a, root, stream := loadedDynamic(t, binary, "site")
		stream.sendEvent("MODIFIED", dynamicConfig("site", "4", "first"))
		live := indexedPerson("kai", "5", "site")
		a.get("kai").ok(live)
		held := a.patch("kai", "5", object{key: "first"})
		for i := range 160 {
			version := fmt.Sprintf("update-%03d", i)
			stream.sendEvent("MODIFIED", dynamicConfig("site", version, version))
		}
		// The resumed watch proves the final value reached the informer
		// while the first write was still in flight.
		close(stream.done)
		resumed := a.ownedRequests(map[string]string{configsPath: "update-159"})[configsPath]
		held.ok(live)
		fresh := indexedPerson("kai", "6", "site")
		a.get("kai").ok(fresh)
		a.patch("kai", "6", object{key: "update-159"}).ok(fresh)
		// A cached root write marks the end of the follow-up work. Any
		// duplicate live read queued ahead of it fails the next expectation.
		marker := ownerRoot("marker")
		root.sendEvent("ADDED", marker)
		a.patch("marker", "1", nil).ok(marker)
		stopManager(a, syscall.SIGTERM, root, resumed)
	})
	for _, mode := range []string{"drain", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			const peer = " --controller=peer,apps/v1,Deployment,dev,message --watch-value=peer,v1,ConfigMap,spec.source.keys,data.value"
			a := startRuntime(t, binary, "manager", devController+sharedFlags+watchValueFlag+peer, false)
			a.discover("/apis/lab.example/v1", groupDiscovery, people)
			a.discover("/apis/apps/v1", appsDiscovery, people)
			b := *a
			b.root = deploymentPath
			a.page("").ok(personList("persons"))
			b.page("").ok(ownedList("Deployment", "deploys"))
			roots := a.scopedWatches(map[string]watchScope{"persons": {people, true}, "deploys": {deploymentPath, true}})
			root, other := roots["persons"], roots["deploys"]
			root.sendEvent("ADDED", indexedPerson("kai", "1", "site"))
			a.discover("/api/v1", coreDiscovery, people)
			a.expect("GET", configsPath, nil).ok(snapshot("first", dynamicConfig("site", "2", "base"), dynamicConfig("progress", "3", "base")).response)
			seed := indexedPerson("kai", "4", "site")
			stream := dynamicSynced(a, configsPath, "first", seed)
			a.patch("kai", "4", object{key: "base"}).ok(seed)

			// More roots than the original 128-entry input buffer. One worker
			// handles registrations in order. The final PATCH proves every
			// previous converged root had a chance to subscribe.
			pending := map[string]string{"kai": "site", "tail": "progress"}
			for i := range 160 {
				name := fmt.Sprintf("root-%03d", i)
				p := indexedPerson(name, "5", "site")
				p["metadata"].(object)["annotations"] = object{key: "base"}
				pending[name] = "site"
				root.sendEvent("ADDED", p)
			}
			tail := indexedPerson("tail", "6", "progress")
			root.sendEvent("ADDED", tail)
			a.patch("tail", "6", object{key: "base"}).ok(tail)
			deploy := func(rv string) object {
				p := indexedDeployment("peer", rv, "progress")
				p["metadata"].(object)["labels"] = object{label: "true"}
				return p
			}
			other.sendEvent("ADDED", deploy("7"))
			b.patch("peer", "7", object{key: "base"}).ok(deploy("7"))

			stream.sendEvent("MODIFIED", dynamicConfig("site", "8", "first"))
			held := a.receive("GET", "one busy root")
			busy := strings.TrimPrefix(held.URL.Path, people+"/")
			if held.Method != "GET" || held.URL.Path != people+"/"+busy || pending[busy] != "site" {
				t.Fatalf("unexpected first read %s %s", held.Method, held.URL)
			}
			a.checkRequest(held, nil)
			for i := range 16 {
				version := fmt.Sprintf("burst-%02d", i)
				stream.sendEvent("MODIFIED", dynamicConfig("site", version, version))
			}
			// The final event targets both controllers. The second must
			// complete a write even while the first worker remains held.
			stream.sendEvent("MODIFIED", dynamicConfig("progress", "9", "next"))
			b.get("peer").ok(deploy("10"))
			b.patch("peer", "10", object{key: "next"}).ok(deploy("10"))
			close(stream.done)
			resumed := a.ownedRequests(map[string]string{configsPath: "9"})[configsPath]
			if mode == "cancel" {
				stopManager(a, syscall.SIGTERM, held, root, other, resumed)
				return
			}
			victim := "root-159"
			if victim == busy {
				victim = "root-158"
			}
			root.sendEvent("DELETED", indexedPerson(victim, "11", "site"))
			delete(pending, victim)
			close(root.done)
			root = a.watch("11")
			// The held read must see the latest cached secondary. The same
			// root is dirty once, and its follow-up GET is already converged.
			live := indexedPerson(busy, "12", "site")
			held.ok(live)
			a.patch(busy, "12", object{key: "burst-15"}).ok(live)
			for len(pending) > 0 {
				r := a.receive("GET", "remaining root")
				name := strings.TrimPrefix(r.URL.Path, people+"/")
				target, ok := pending[name]
				if !ok || r.Method != "GET" || r.URL.Path != people+"/"+name {
					t.Fatalf("unexpected or repeated read %s %s", r.Method, r.URL)
				}
				a.checkRequest(r, nil)
				p := indexedPerson(name, "13", target)
				want := "burst-15"
				if target == "progress" {
					want = "next"
				}
				if name == busy {
					p["metadata"].(object)["annotations"] = object{key: want}
				}
				r.ok(p)
				if name != busy {
					a.patch(name, "13", object{key: want}).ok(p)
				}
				delete(pending, name)
			}
			stopManager(a, syscall.SIGTERM, root, other, resumed)
		})
	}
}
