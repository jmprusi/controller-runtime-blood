package conformance

import (
	"fmt"
	"net/url"
	"syscall"
	"testing"
)

func TestRequestHandlers(t *testing.T) {
	binary := clientBinary(t)
	const (
		scope      = personVersion + " Person dev"
		cli        = scope + " --watch --selector=" + label + "=true"
		discovery  = "/apis/lab.example/v1"
		handler    = " --handle-request="
		config     = handler + "v1,ConfigMap,"
		deployment = handler + "apps/v1,Deployment,"
		initial    = config + "initial,data.seed"
		create     = config + "create,data.add"
		update     = config + "update-old,data.before" + config + "update-new,data.after"
		removed    = config + "delete,data.deleted"
		missing    = config + "unknown-delete,data.absent"
		all        = initial + create + update + removed + missing
		filter     = " --watch-filter=requests,v1,ConfigMap,"
	)
	item := func(name, rv, tag string) object {
		p := indexedConfig(name, rv)
		p["data"] = object{"seed": "initial-" + tag, "add": "created-" + tag, "before": "old-" + tag, "after": "new-" + tag, "deleted": "deleted-" + tag, "absent": "absent-" + tag}
		return p
	}
	start := func(t *testing.T, flags string, rows []object, initialKeys ...string) (*reconcileAPI, request, request) {
		t.Helper()
		a := startRuntime(t, binary, "requests", cli+flags, false)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		a.page("").ok(personList("root"))
		a.expect("GET", configsPath, nil).ok(snapshot("items", rows...).response)
		var reads []object
		for _, name := range initialKeys {
			reads = append(reads, ownerRoot(name))
		}
		streams := a.ownedRequests(map[string]string{people: "root", configsPath: "items"}, reads...)
		return a, streams[people], streams[configsPath]
	}
	t.Run("distinct-phases", func(t *testing.T) {
		a, r, s := start(t, all, []object{item("link", "1", "seed")}, "initial-seed")
		s.sendEvent("MODIFIED", item("link", "1", "duplicate"))
		s.sendEvent("MODIFIED", item("link", "2", "latest"))
		a.ownedRequests(nil, ownerRoot("old-seed"), ownerRoot("new-latest"))
		stale := item("link", "3", "stale")
		stale["metadata"].(object)["uid"] = "other"
		s.sendEvent("DELETED", stale)
		// The actual tombstone is passed to the handler, unlike the union
		// of old and new associations used by the mapping helper.
		s.sendEvent("DELETED", item("link", "4", "wire"))
		a.get("deleted-wire").reject(404)
		s.sendEvent("DELETED", item("never-seen", "5", "unknown"))
		a.get("deleted-unknown").reject(404)
		s.sendEvent("ADDED", item("link", "6", "again"))
		a.get("created-again").reject(404)
		s.sendEvent("DELETED", indexedConfig("link", "7"))
		close(s.done)
		resumed := a.ownedRequests(map[string]string{configsPath: "7"})[configsPath]
		stopManager(a, syscall.SIGTERM, r, resumed)
	})
	t.Run("relist-only-after-last-page", func(t *testing.T) {
		rows := []object{item("gone", "1", "lost"), item("keep", "2", "stable"), item("changed", "3", "prior")}
		a, r, s := start(t, all, rows, "initial-lost", "initial-stable", "initial-prior")
		s.sendEvent("ERROR", exchange{}.reject(410).response)
		close(s.done)
		first := snapshot("fresh", item("keep", "2", "stable"), item("changed", "4", "now")).response
		first["metadata"].(object)["continue"] = "tail"
		a.expect("GET", configsPath, nil).ok(first)
		a.expect("GET", configsPath, url.Values{"continue": {"tail"}}).ok(snapshot("fresh", item("added", "5", "seen")).response)
		resumed := a.ownedRequests(map[string]string{configsPath: "fresh"}, ownerRoot("absent-lost"), ownerRoot("created-seen"), ownerRoot("old-prior"), ownerRoot("new-now"))[configsPath]
		stopManager(a, syscall.SIGTERM, r, resumed)
	})
	t.Run("filter-retains-previous-snapshot", func(t *testing.T) {
		a, r, s := start(t, filter+"labels"+update, []object{item("link", "1", "first")})
		s.sendEvent("MODIFIED", item("link", "2", "filtered"))
		close(s.done)
		next := a.ownedRequests(map[string]string{configsPath: "2"})[configsPath]
		latest := item("link", "3", "now")
		latest["metadata"].(object)["labels"] = object{"track": "blue"}
		next.sendEvent("MODIFIED", latest)
		a.ownedRequests(nil, ownerRoot("old-filtered"), ownerRoot("new-now"))
		replacement := item("link", "4", "replacement")
		replacement["metadata"].(object)["uid"] = "replacement"
		replacement["metadata"].(object)["labels"] = object{"track": "blue"}
		next.sendEvent("MODIFIED", replacement)
		a.ownedRequests(nil, ownerRoot("old-now"), ownerRoot("new-replacement"))
		stopManager(a, syscall.SIGTERM, r, next)
	})
	t.Run("independent-declarations", func(t *testing.T) {
		const flags = deployment + "update-old,spec.source.keys[*].previous --map-request=v1,ConfigMap,data.value" + deployment + "update-new,spec.source.keys[*].current"
		a := startRuntime(t, binary, "requests", cli+flags, true)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/apis/apps/v1", appsDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		a.page("").ok(personList("root"))
		first := indexedDeployment("links", "1", []object{{"previous": "alpha"}, {"previous": "both"}, {"current": "wrong"}})
		a.expect("GET", deploymentPath, nil).ok(ownedList("Deployment", "deps", first))
		a.expect("GET", configsPath, nil).ok(snapshot("configs").response)
		w := a.ownedRequests(map[string]string{people: "root", deploymentPath: "deps", configsPath: "configs"})
		d := w[deploymentPath]
		d.sendEvent("MODIFIED", indexedDeployment("links", "2", []object{
			{"current": []any{"", nil, "../other", "prod/name", "x?y", "alpha", "both", "both", "beta"}},
			{"current": false}, {"previous": "wrong"}, {"other": "skip"},
		}))
		for _, name := range []string{"alpha", "beta", "both"} {
			a.get(name).reject(404)
		}
		d.sendEvent("DELETED", indexedDeployment("links", "3", "ignored"))
		close(d.done)
		d = a.ownedRequests(map[string]string{deploymentPath: "3"})[deploymentPath]
		w[configsPath].sendEvent("ADDED", dynamicConfig("link", "3", "plain"))
		a.get("plain").reject(404)
		stopManager(a, syscall.SIGTERM, d, w[people], w[configsPath])
	})
	t.Run("coalesced-while-active", func(t *testing.T) {
		a, r, s := start(t, " --workers=2"+config+"update-new,data.value", nil)
		s.sendEvent("ADDED", dynamicConfig("source", "1", "silent"))
		s.sendEvent("MODIFIED", dynamicConfig("source", "2", "kai"))
		held := a.get("kai")
		for i := 3; i <= 14; i++ {
			s.sendEvent("MODIFIED", dynamicConfig("source", fmt.Sprint(i), "kai"))
		}
		close(s.done)
		resumed := a.ownedRequests(map[string]string{configsPath: "14"})[configsPath]
		held.reject(404)
		a.get("kai").reject(404)
		resumed.sendEvent("MODIFIED", dynamicConfig("source", "15", "other"))
		a.get("other").reject(404)
		stopManager(a, syscall.SIGTERM, r, resumed)
	})
	const mapping = " --map-request=v1,ConfigMap,data.value"
	for name, args := range map[string]string{
		"without-watch": scope + create, "duplicate": cli + initial + initial, "repeat-phase": cli + removed + config + "delete,data.other",
		"map-first": cli + mapping + missing, "handler-first": cli + missing + mapping, "self": cli + handler + "lab.example/v1,Person,create,metadata.name",
		"dynamic": cli + create + " --watch-dependency=v1,ConfigMap,site", "missing-event": cli + config + ",data.value",
		"unknown": cli + config + "update,data.value", "empty-field": cli + config + "delete,", "invalid-field": cli + config + "delete,spec..name",
		"extra": cli + initial + ",other", "too-few": cli + config + "initial", "bad-version": cli + handler + "a/b/c,ConfigMap,initial,data.seed",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "requests", args, false).finish(true) })
	}
}
