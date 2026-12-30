package conformance

import (
	"maps"
	"strings"
	"syscall"
	"testing"
)

func TestManagerDynamicInformerSubscriptions(t *testing.T) {
	binary := clientBinary(t)
	const count = " --watch-count=dev-sync,apps/v1,Deployment,spec.source.keys,spec.binding.keys"
	person := func(rv string, keys any, extra object) object {
		p := indexedPerson("kai", rv, keys)
		maps.Copy(p["spec"].(object), extra)
		return p
	}
	start := func(t *testing.T, clauses string, keys any, extra object, want string, items ...object) (*reconcileAPI, request, request) {
		t.Helper()
		a, root := startDynamic(t, binary, count+clauses)
		root.sendEvent("ADDED", person("1", keys, extra))
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", items...))
		live := person("2", keys, extra)
		stream := dynamicSynced(a, deploymentPath, "deps", live)
		a.patch("kai", "2", object{key: want}).ok(live)
		return a, root, stream
	}
	for name, clauses := range map[string]string{
		"union":     ",name:spec.names,match:spec.teams=spec.owners,team=blue,name:spec.backups,field:spec.tiers=public,match:spec.zone=spec.regions",
		"reordered": ",match:spec.zone=spec.regions,field:spec.tiers=public,name:spec.backups,team=blue,match:spec.teams=spec.owners,name:spec.names",
	} {
		t.Run(name, func(t *testing.T) {
			dep := func(name, rv string, keys, teams any, zone, team, tier string) object {
				d := indexedDeployment(name, rv, keys)
				d["metadata"].(object)["labels"] = object{"team": team}
				maps.Copy(d["spec"].(object), object{"teams": teams, "zone": zone, "tiers": []string{"other", tier}})
				return d
			}
			keys := []string{"x", "x"}
			extra := object{
				"names":   []any{"", nil, "named", "both", "blocked", "named"},
				"backups": []string{"backup", "both", "filtered"},
				"owners":  []any{"ops", 3, "dev", "ops"},
				"regions": "west",
			}
			// Five objects each match one clause. "both" matches all five.
			// A string in the wrong field must not match another clause.
			a, root, stream := start(t, clauses, keys, extra, "6",
				dep("primary", "1", "x", nil, "", "blue", "public"),
				dep("named", "2", nil, nil, "", "blue", "public"),
				dep("backup", "3", nil, nil, "", "blue", "public"),
				dep("owner", "4", nil, []string{"qa", "dev"}, "", "blue", "public"),
				dep("regional", "5", nil, nil, "west", "blue", "public"),
				dep("both", "6", keys, []string{"ops", "dev"}, "west", "blue", "public"),
				dep("blocked", "7", nil, nil, "", "green", "public"),
				dep("filtered", "8", nil, nil, "", "blue", "private"),
				dep("x", "9", "named", "west", "ops", "blue", "public"))
			change := func(event string, item object, rv, want string) {
				t.Helper()
				stream.sendEvent(event, item)
				live := person(rv, keys, extra)
				a.get("kai").ok(live)
				a.patch("kai", rv, object{key: want}).ok(live)
			}
			change("MODIFIED", dep("both", "10", keys, []string{"ops", "dev"}, "west", "blue", "private"), "11", "5")
			change("MODIFIED", dep("blocked", "12", nil, nil, "", "blue", "public"), "13", "6")
			change("MODIFIED", dep("filtered", "14", nil, nil, "", "blue", "public"), "15", "7")
			change("MODIFIED", dep("owner", "16", nil, "qa", "", "blue", "public"), "17", "6")
			change("DELETED", ownedItem("Deployment", "regional", "18"), "19", "5")
			change("DELETED", ownedItem("Deployment", "backup", "20"), "21", "4")
			stream.sendEvent("ERROR", exchange{}.reject(410).response)
			close(stream.done)
			a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "fresh",
				dep("both", "22", keys, "dev", "west", "blue", "public"),
				dep("new", "23", nil, "ops", "", "blue", "public"),
				dep("named", "24", nil, nil, "", "blue", "public")))
			live := person("25", keys, extra)
			resumed := dynamicSynced(a, deploymentPath, "fresh", live)
			a.patch("kai", "25", object{key: "3"}).ok(live)
			stopManager(a, syscall.SIGTERM, root, resumed)
		})
	}
	t.Run("partial-rebind-and-remove", func(t *testing.T) {
		const clauses = ",match:spec.source.keys=spec.more,name:spec.names,match:spec.source.keys=spec.other"
		extra := object{"more": []string{"b", "c", "b"}, "other": "d", "names": []string{"named", "also", "b"}}
		a, root, stream := start(t, clauses, "a", extra, "6",
			indexedDeployment("a", "1", "a"),
			indexedDeployment("b", "2", "b"),
			indexedDeployment("c", "3", []string{"b", "c"}),
			indexedDeployment("d", "4", "d"),
			indexedDeployment("named", "5", nil),
			indexedDeployment("also", "6", nil),
			indexedDeployment("future", "7", "e"))
		rebind := func(rv, want string, fields object) {
			t.Helper()
			// The primary field stays empty. New subscriptions must reuse the
			// same snapshot as long as any name or match clause is active.
			p := person(rv, nil, fields)
			root.sendEvent("MODIFIED", p)
			a.patch("kai", rv, object{key: want}).ok(p)
		}
		next := object{"more": "e", "other": "d", "names": "named"}
		rebind("8", "3", next)
		stream.sendEvent("MODIFIED", indexedDeployment("a", "9", "a"))
		stream.sendEvent("MODIFIED", indexedDeployment("b", "10", "b"))
		stream.sendEvent("MODIFIED", indexedDeployment("also", "11", nil))
		close(stream.done)
		stream = a.ownedRequests(map[string]string{deploymentPath: "11"})[deploymentPath]
		stream.sendEvent("DELETED", ownedItem("Deployment", "d", "12"))
		live := person("13", nil, next)
		a.get("kai").ok(live)
		a.patch("kai", "13", object{key: "2"}).ok(live)
		onlyName := object{"names": []any{nil, "", "named"}}
		rebind("14", "1", onlyName)
		stream.sendEvent("DELETED", ownedItem("Deployment", "future", "15"))
		close(stream.done)
		stream = a.ownedRequests(map[string]string{deploymentPath: "15"})[deploymentPath]
		stream.sendEvent("DELETED", ownedItem("Deployment", "named", "16"))
		last := person("17", nil, onlyName)
		a.get("kai").ok(last)
		a.patch("kai", "17", object{key: "0"}).ok(last)
		rebind("18", "0", object{"names": []any{nil, "", 5}, "other": ""})
		disconnected(t, stream)
		stopManager(a, syscall.SIGTERM, root)
	})
	t.Run("extra-clauses-only", func(t *testing.T) {
		const clauses = ",match:spec.source.keys=spec.more,name:spec.names"
		extra := object{"names": "named", "more": "second"}
		a, root, stream := start(t, clauses, []any{"", nil}, extra, "2",
			indexedDeployment("named", "1", "unrelated"), indexedDeployment("field", "2", "second"))
		stream.sendEvent("ADDED", indexedDeployment("third", "3", "second"))
		live := person("4", nil, extra)
		a.get("kai").ok(live)
		a.patch("kai", "4", object{key: "3"}).ok(live)
		stopManager(a, syscall.SIGTERM, root, stream)
	})
	static := strings.Replace(count, "--watch-count", "--cache-count", 1)
	for name, flags := range map[string]string{
		"empty-name":          count + ",name:",
		"name-path":           count + ",name:spec..names",
		"assigned-name":       count + ",name:spec.names=x",
		"empty-match":         count + ",match:",
		"match-no-equals":     count + ",match:spec.teams",
		"missing-event-path":  count + ",match:=spec.names",
		"missing-root-path":   count + ",match:spec.owners=",
		"match-event-path":    count + ",match:spec..teams=spec.owners",
		"match-root-path":     count + ",match:spec.teams=spec.owners[0]",
		"match-extra-equals":  count + ",match:spec.teams=spec.owners=x",
		"filter-before-match": count + ",field:spec.teams=x,match:spec.teams=spec.owners",
		"filter-after-match":  count + ",match:spec.teams=spec.owners,field:spec.teams=x",
		"filter-before-name":  count + ",field:metadata.name=site,name:spec.names",
		"filter-after-name":   count + ",name:spec.names,field:metadata.name=site",
		"static-name":         static + ",name:spec.names",
		"static-match":        static + ",match:spec.teams=spec.owners",
	} {
		t.Run("invalid-"+name, func(t *testing.T) {
			startRuntime(t, binary, "manager", devController+sharedFlags+flags, false).finish(true)
		})
	}
}
