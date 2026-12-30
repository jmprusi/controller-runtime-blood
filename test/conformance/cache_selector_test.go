package conformance

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
)

func TestManagerCacheSelector(t *testing.T) {
	binary := clientBinary(t)
	const (
		count = " --watch-count=dev-sync,apps/v1,Deployment,spec.source.keys,spec.binding.keys"
		valid = devController + sharedFlags
		flag  = "--cache-selector=dev-sync,"
	)
	// Pass each selector as a single argument. Spaces and commas inside set
	// expressions belong to the Kubernetes selector grammar.
	manager := func(t *testing.T, flags string, selectors ...string) *reconcileAPI {
		t.Helper()
		a := &reconcileAPI{}
		a.queueAPI = startScripted(t, binary, func(s *httptest.Server) []string {
			s.Start()
			args := []string{"manager", strings.TrimPrefix(s.URL, "http://127.0.0.1:")}
			args = append(args, selectors...)
			return append(args, strings.Fields(flags)...)
		})
		return a
	}
	start := func(t *testing.T, mode, extra, selector, want string, items ...object) (*reconcileAPI, request, request) {
		t.Helper()
		a := manager(t, valid+strings.Replace(count, "watch-count", mode, 1)+extra, flag+selector)
		a.discover("/apis/lab.example/v1", groupDiscovery, people)
		if mode == "cache-count" {
			a.discover("/apis/apps/v1", appsDiscovery, people)
		}
		a.page("").ok(personList("root"))
		// All requirements are local. The unfiltered secondary LIST and
		// WATCH must still carry rows that can later enter the selection.
		list := func() { a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", items...)) }
		live := indexedPerson("kai", "1", "x")
		var root, stream request
		if mode == "watch-count" {
			root = a.watch("root")
			root.sendEvent("ADDED", live)
			a.discover("/apis/apps/v1", appsDiscovery, people)
			list()
			stream = dynamicSynced(a, deploymentPath, "deps", live)
		} else {
			list()
			streams := a.ownedRequests(map[string]string{people: "root", deploymentPath: "deps"})
			root, stream = streams[people], streams[deploymentPath]
			root.sendEvent("ADDED", live)
			a.get("kai").ok(live)
		}
		a.patch("kai", "1", object{key: want}).ok(live)
		return a, root, stream
	}
	for _, mode := range []string{"watch-count", "cache-count"} {
		t.Run(mode+"-and-filters", func(t *testing.T) {
			const selector = "lab.example/zone in (east, west),stage notin (test, archived),enabled,!retired,revision>3,revision<9,tier!=trial,mode==stable,empty=,group=blue"
			const extra = ",service=frontend,field:spec.phase=running"
			dep := func(name, rv, k, v string) object {
				d := indexedDeployment(name, rv, "x")
				labels := object{"lab.example/zone": "east", "enabled": "", "revision": "005", "mode": "stable", "empty": "", "group": "blue", "service": "frontend"}
				d["spec"].(object)["phase"] = "running"
				switch k {
				case "phase":
					d["spec"].(object)["phase"] = v
				case "": // unchanged matching row
				default:
					if v == "<absent>" {
						delete(labels, k)
					} else {
						labels[k] = v
					}
				}
				d["metadata"].(object)["labels"] = labels
				return d
			}
			items := []object{dep("first", "1", "", ""), dep("second", "2", "lab.example/zone", "west")}
			for i, pair := range [][2]string{
				{"lab.example/zone", "eastern"}, {"stage", "test"}, {"stage", "archived"}, {"enabled", "<absent>"}, {"retired", ""},
				{"revision", "3"}, {"revision", "9"}, {"revision", "four"}, {"revision", "<absent>"}, {"tier", "trial"},
				{"mode", "preview"}, {"empty", "<absent>"}, {"group", "green"}, {"service", "backend"}, {"phase", "pending"},
			} {
				items = append(items, dep(fmt.Sprintf("excluded-%d", i), "3", pair[0], pair[1]))
			}
			a, root, stream := start(t, mode, extra, selector, "2", items...)
			change := func(item object, rv, want string) {
				t.Helper()
				stream.sendEvent("MODIFIED", item)
				live := indexedPerson("kai", rv, "x")
				a.get("kai").ok(live)
				a.patch("kai", rv, object{key: want}).ok(live)
			}
			change(dep("excluded-4", "4", "", ""), "5", "3")
			change(dep("first", "6", "stage", "test"), "7", "2")
			change(dep("second", "8", "revision", "9"), "9", "1")
			stopManager(a, syscall.SIGTERM, root, stream)
		})
	}
	t.Run("contextual-keywords-and-empty-set", func(t *testing.T) {
		matching := indexedDeployment("first", "1", "x")
		matching["metadata"].(object)["labels"] = object{"in": "notin", "notin": "in", "empty": ""}
		missing := indexedDeployment("absent", "2", "x")
		missing["metadata"].(object)["labels"] = object{"in": "notin", "notin": "in"}
		wrong := indexedDeployment("wrong", "3", "x")
		wrong["metadata"].(object)["labels"] = object{"in": "notin", "notin": "in", "empty": "other"}
		a, root, stream := start(t, "watch-count", "", "in in (notin, in),notin==in,empty in ()", "1", matching, missing, wrong)
		stopManager(a, syscall.SIGTERM, root, stream)
	})
	t.Run("decimal-boundary", func(t *testing.T) {
		var items []object
		for i, rev := range []string{"9223372036854775807", "9223372036854775806", "9223372036854775808"} {
			p := indexedDeployment(fmt.Sprintf("r%d", i), "1", "x")
			p["metadata"].(object)["labels"] = object{"revision": rev}
			items = append(items, p)
		}
		a, root, stream := start(t, "cache-count", "", "revision>9223372036854775806", "1", items...)
		stopManager(a, syscall.SIGTERM, root, stream)
	})
	for name, selector := range map[string]string{
		"empty": "", "whitespace": "   ", "trailing": "a=b,", "missing-set": "x in a", "bad-set": "x in (a, b", "empty-key": "=b",
		"bad-prefix": "BAD_prefix/team=blue", "bad-key": "a/b/c=blue", "bad-value": "color=oops!", "negative": "version>-1",
		"overflow": "version>9223372036854775808", "non-numeric": "version<two", "unsupported": "version>=5", "empty-not": "!",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { manager(t, valid+count, flag+selector).finish(true) })
	}
	for name, tc := range map[string]struct {
		flags     string
		selectors []string
	}{
		"unknown":       {valid + count, []string{"--cache-selector=other,x"}},
		"missing-comma": {valid + count, []string{"--cache-selector=dev-sync"}},
		"dangling":      {valid, []string{flag + "x"}},
		"duplicate":     {valid + count, []string{flag + "x", flag + "y"}},
		"watch-value":   {valid + watchValueFlag, []string{flag + "x"}},
		"cache-value":   {valid + " --cache-value=dev-sync,v1,ConfigMap,spec.name,data.value", []string{flag + "x"}},
	} {
		t.Run("invalid-"+name, func(t *testing.T) { manager(t, tc.flags, tc.selectors...).finish(true) })
	}
}
