package conformance

import (
	"io"
	"net/http/httptest"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"
)

// A streaming replacement keeps the last delivered cursor. A bootstrap or
// a retry after the server rejects that cursor asks for the latest snapshot.
func watchListQuery(selector, rv string) url.Values {
	q := url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "sendInitialEvents": {"true"}, "resourceVersionMatch": {"NotOlderThan"}}
	if selector != "" {
		q.Set("labelSelector", selector)
	}
	if rv != "" {
		q.Set("resourceVersion", rv)
	}
	return q
}

func TestManagerWatchList(t *testing.T) {
	binary := clientBinary(t)
	const (
		flag      = " --watch-list"
		manager   = devController + sharedFlags + flag
		discovery = "/apis/lab.example/v1"
		endKey    = "k8s.io/initial-events-end"
		selected  = label + "=true"
	)
	query := func(selector string) url.Values { return watchListQuery(selector, "") }
	boundary := func(version, kind, rv string) object {
		return object{"apiVersion": version, "kind": kind, "metadata": object{"resourceVersion": rv, "annotations": object{endKey: "true"}}}
	}
	syncRoot := func(r request, rv string) { r.sendEvent("BOOKMARK", boundary(personVersion, "Person", rv)) }
	start := func(t *testing.T, flags string) (*reconcileAPI, request) {
		t.Helper()
		a := startRuntime(t, binary, "manager", manager+flags, false)
		a.discover(discovery, groupDiscovery, people)
		return a, a.expect("GET", people, query(selected))
	}
	// Collect initial feeds before committing any of them. Their start order
	// is independent of controller registration and discovery order.
	pair := func(a *reconcileAPI, root string, rootQuery url.Values) (request, request) {
		a.t.Helper()
		streams := map[string]request{}
		for range 2 {
			r := a.receive("GET", "initial watch")
			path := r.URL.Path
			if r.Method != "GET" || (path != root && path != configsPath) || streams[path].Request != nil {
				a.t.Fatalf("unexpected %s %s", r.Method, r.URL)
			}
			if path == root {
				a.checkRequest(r, rootQuery)
			} else {
				a.checkRequest(r, query(""))
			}
			streams[path] = r
		}
		return streams[root], streams[configsPath]
	}
	pending := func(a *reconcileAPI) {
		a.t.Helper()
		select {
		case r := <-a.requests:
			a.t.Fatalf("published before initial bookmark: %s %s", r.Method, r.URL)
		case <-a.exited:
			a.t.Fatalf("exited during initial sync: %s", a.output)
		case <-time.After(100 * time.Millisecond):
		}
	}
	drift := func(name, rv string) object {
		p := indexedPerson(name, rv, "site")
		p["spec"].(object)["message"] = "value-" + rv
		return p
	}
	t.Run("atomic-then-live", func(t *testing.T) {
		const flags = " --list-page-size=1 --watch-label-selector=dev-sync,lab.example/v1,Person,tier=a --watch-field-selector=dev-sync,lab.example/v1,Person,metadata.name!=old"
		a, addr := probedManager(t, binary, manager+flags+mapConfigs)
		a.discover(discovery, groupDiscovery, people)
		a.discover("/api/v1", coreDiscovery, people)
		q := query(selected + ",tier=a")
		q.Set("fieldSelector", "metadata.name!=old")
		root, configs := pair(a, people, q)
		root.sendEvent("ADDED", drift("kai", "1"))
		syncRoot(root, "first")
		// This live change follows one boundary while the other feed still
		// contains an incomplete snapshot. Neither can dispatch work yet.
		root.sendEvent("ADDED", drift("other", "2"))
		unmarked := boundary("v1", "ConfigMap", "3")
		delete(unmarked["metadata"].(object), "annotations")
		configs.sendEvent("BOOKMARK", unmarked)
		almost := boundary("v1", "ConfigMap", "4")
		almost["metadata"].(object)["annotations"] = object{endKey: "false"}
		configs.sendEvent("BOOKMARK", almost)
		pending(a)
		checkProbe(t, addr, "GET", "/readyz", 503)
		configs.sendEvent("BOOKMARK", boundary("v1", "ConfigMap", "5"))
		for _, it := range [][2]string{{"kai", "1"}, {"other", "2"}} {
			a.patch(it[0], it[1], object{key: "value-" + it[1]}).ok(drift(it[0], it[1]))
		}
		checkProbe(t, addr, "GET", "/readyz", 200)
		root.sendEvent("MODIFIED", drift("kai", "6"))
		a.patch("kai", "6", object{key: "value-6"}).ok(drift("kai", "6"))
		close(root.done)
		q.Del("resourceVersionMatch")
		q.Del("sendInitialEvents")
		q.Set("resourceVersion", "6")
		resume := a.expect("GET", people, q)
		stopManager(a, syscall.SIGTERM, resume, configs)
	})
	t.Run("boundary-cursor-and-expiry", func(t *testing.T) {
		a, r := start(t, " --list-page-size=2")
		syncRoot(r, "rv+/=")
		close(r.done)
		a.watch("rv+/=").reject(410)
		// A handshake 410 reopens a streaming snapshot first. Only the
		// rejection of that replacement should trigger the ordinary LIST.
		a.expect("GET", people, watchListQuery(selected, "rv+/=")).reject(422)
		a.expect("GET", people, url.Values{"labelSelector": {selected}, "limit": {"2"}}).ok(personList("next"))
		resume := a.watch("next")
		resume.sendEvent("ADDED", drift("kai", "3"))
		a.patch("kai", "3", object{key: "value-3"}).ok(drift("kai", "3"))
		stopManager(a, syscall.SIGTERM, resume)
	})
	expire := func(r request) {
		r.sendEvent("ERROR", exchange{}.reject(410).response)
		close(r.done)
	}
	t.Run("replacement-repeated-expiry", func(t *testing.T) {
		const field = "metadata.name!=old"
		a, addr := probedManager(t, binary, manager+" --watch-field-selector=dev-sync,lab.example/v1,Person,"+field)
		a.discover(discovery, groupDiscovery, people)
		open := func(rv string) request {
			t.Helper()
			q := watchListQuery(selected, rv)
			q.Set("fieldSelector", field)
			return a.expect("GET", people, q)
		}
		first := open("")
		syncRoot(first, "one")
		first.sendEvent("ADDED", drift("kai", "live+/="))
		a.patch("kai", "live+/=", object{key: "value-live+/="}).ok(drift("kai", "live+/="))
		checkProbe(t, addr, "GET", "/readyz", 200)
		expire(first)
		next := open("live+/=")
		next.sendEvent("ADDED", drift("kai", "new"))
		pending(a)
		// Expiry invalidates readiness until this feed publishes again.
		checkProbe(t, addr, "GET", "/readyz", 503)
		syncRoot(next, "two")
		a.patch("kai", "new", object{key: "value-new"}).ok(drift("kai", "new"))
		checkProbe(t, addr, "GET", "/readyz", 200)
		// The same connection now processes live events again, including
		// ordinary bookmarks that advance the next replacement's cursor.
		next.sendEvent("MODIFIED", drift("kai", "later"))
		a.patch("kai", "later", object{key: "value-later"}).ok(drift("kai", "later"))
		next.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"resourceVersion": "watermark"}})
		expire(next)
		last := open("watermark")
		last.sendEvent("ADDED", drift("other", "fresh"))
		pending(a)
		syncRoot(last, "three")
		a.patch("other", "fresh", object{key: "value-fresh"}).ok(drift("other", "fresh"))
		close(last.done)
		q := url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {"three"}, "labelSelector": {selected}, "fieldSelector": {field}}
		stopManager(a, syscall.SIGTERM, a.expect("GET", people, q))
	})
	for _, mode := range []string{"eof", "422", "twice-expired"} {
		t.Run("replacement-fallback-"+mode, func(t *testing.T) {
			a, first := start(t, " --list-page-size=1")
			syncRoot(first, "first")
			expire(first)
			replacement := a.expect("GET", people, watchListQuery(selected, "first"))
			switch mode {
			case "eof":
				replacement.sendEvent("ADDED", drift("discard", "draft"))
				pending(a)
				close(replacement.done)
			case "422":
				replacement.reject(422)
			case "twice-expired":
				replacement.reject(410)
				latest := a.expect("GET", people, query(selected))
				latest.sendEvent("ADDED", drift("discard", "draft"))
				expire(latest)
			}
			q := url.Values{"labelSelector": {selected}, "limit": {"1"}}
			page := personList("snapshot", ownerRoot("fresh"))
			page["metadata"].(object)["continue"] = "page+/="
			a.expect("GET", people, q).ok(page)
			q.Set("continue", "page+/=")
			a.expect("GET", people, q).ok(personList("snapshot"))
			stream := a.watch("snapshot")
			stream.sendEvent("MODIFIED", drift("fresh", "2"))
			a.patch("fresh", "2", object{key: "value-2"}).ok(drift("fresh", "2"))
			stopManager(a, syscall.SIGTERM, stream)
		})
	}
	t.Run("replacement-expired-cursor", func(t *testing.T) {
		a, first := start(t, "")
		syncRoot(first, "before")
		expire(first)
		replacement := a.expect("GET", people, watchListQuery(selected, "before"))
		replacement.sendEvent("ADDED", drift("discard", "draft"))
		expire(replacement)
		// An expired cursor before the replacement boundary is forgotten
		// once. None of the attempted snapshot's rows may escape.
		latest := a.expect("GET", people, query(selected))
		latest.sendEvent("ADDED", drift("kai", "6"))
		pending(a)
		syncRoot(latest, "after")
		a.patch("kai", "6", object{key: "value-6"}).ok(drift("kai", "6"))
		stopManager(a, syscall.SIGTERM, latest)
	})
	for _, mode := range []string{"live", "replacement"} {
		t.Run("forbidden-expiry-"+mode, func(t *testing.T) {
			a, first := start(t, "")
			syncRoot(first, "one")
			var attempt request
			if mode == "live" {
				close(first.done)
				attempt = a.watch("one")
			} else {
				expire(first)
				attempt = a.expect("GET", people, watchListQuery(selected, "one"))
			}
			// A contradictory body cannot turn an HTTP 403 into a retry.
			attempt.reply(exchange{status: 403, response: exchange{}.reject(410).response})
			a.finish(true)
		})
	}
	t.Run("replacement-missing-key", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", personVersion+" Person dev --watch --metadata-only --selector=tier=a"+flag, false)
		a.discover(discovery, groupDiscovery, people)
		first := expectAccept(t, a.expect("GET", people, query("tier=a")), acceptPartial)
		p := partialObject(ownerRoot("kai"))
		first.sendEvent("ADDED", p)
		first.sendEvent("BOOKMARK", boundary(metaVersion, partialKind, "2"))
		expectAccept(t, a.get("kai"), acceptPartial).ok(p)
		expire(first)
		replacement := expectAccept(t, a.expect("GET", people, watchListQuery("tier=a", "2")), acceptPartial)
		pending(a)
		replacement.sendEvent("BOOKMARK", boundary(metaVersion, partialKind, "3"))
		expectAccept(t, a.get("kai"), acceptPartial).reject(404)
		stopManager(a, syscall.SIGTERM, replacement)
	})
	t.Run("dynamic-projection-tls", func(t *testing.T) {
		const flags = " --metadata-only=dev-sync,v1,ConfigMap --strip-managed-fields=dev-sync,v1,ConfigMap --watch-value=dev-sync,v1,ConfigMap,spec.binding.keys,metadata.managedFields[*].manager"
		a := startRuntime(t, binary, "manager", manager+flags, true)
		a.discover(discovery, groupDiscovery, people)
		root := expectAccept(t, a.expect("GET", people, query(selected)), "application/json")
		p := indexedPerson("kai", "1", "site")
		root.sendEvent("ADDED", p)
		syncRoot(root, "2")
		a.discover("/api/v1", coreDiscovery, people)
		c := expectAccept(t, a.expect("GET", configsPath, query("")), acceptPartial)
		cm := indexedConfig("site", "3")
		cm["metadata"].(object)["managedFields"] = []object{{"manager": "ignored", "operation": "Update", "apiVersion": "v1", "fieldsType": "FieldsV1", "fieldsV1": object{"f:data": object{}}}}
		c.sendEvent("ADDED", partialObject(cm))
		pending(a)
		c.sendEvent("BOOKMARK", boundary(metaVersion, partialKind, "4"))
		a.get("kai").ok(p)
		a.patch("kai", "1", nil).ok(p)
		c.sendEvent("DELETED", partialObject(indexedConfig("site", "5")))
		a.get("kai").reject(404)
		stopManager(a, syscall.SIGTERM, root, c)
	})
	t.Run("requests", func(t *testing.T) {
		a := startRuntime(t, binary, "requests", personVersion+" Person dev --watch --metadata-only --selector=tier=a"+flag, false)
		a.discover(discovery, groupDiscovery, people)
		stream := expectAccept(t, a.expect("GET", people, query("tier=a")), acceptPartial)
		p := partialObject(ownerRoot("kai"))
		stream.sendEvent("ADDED", p)
		stream.sendEvent("BOOKMARK", boundary(metaVersion, partialKind, "2"))
		expectAccept(t, a.get("kai"), acceptPartial).ok(p)
		stream.sendEvent("DELETED", partialObject(indexedPerson("kai", "3", "site")))
		expectAccept(t, a.get("kai"), acceptPartial).reject(404)
		stopManager(a, syscall.SIGTERM, stream)
	})
	t.Run("operator", func(t *testing.T) {
		a := startRuntime(t, binary, "operator", "dev --watch"+flag, false)
		a.discover(discovery, greetingDiscovery, greetings)
		a.discover("/api/v1", coreDiscovery, greetings)
		roots, configs := pair(a, greetings, query(""))
		invalid := greeting("kai", "1", nil)
		roots.sendEvent("ADDED", invalid)
		roots.sendEvent("BOOKMARK", boundary(personVersion, "Greeting", "2"))
		configs.sendEvent("BOOKMARK", boundary("v1", "ConfigMap", "3"))
		operatorMutation(a, "PATCH", greetings+"/kai/status", object{"metadata": object{"resourceVersion": "1"}, "status": greetingStatus(3, "InvalidSpec")}).ok(invalid)
		stopManager(a, syscall.SIGTERM, roots, configs)
	})
	t.Run("rollout", func(t *testing.T) {
		a := startRuntime(t, binary, "rollout", "dev --watch"+flag, false)
		a.discover("/apis/apps/v1", rolloutDiscovery, deploymentPath)
		root := a.expect("GET", deploymentPath, query(reloadLabel+"=true"))
		p := rolloutRoot("Deployment", "1", object{}, "stale")
		root.sendEvent("ADDED", p)
		root.sendEvent("BOOKMARK", boundary("apps/v1", "Deployment", "2"))
		rolloutPatch(a, deploymentPath, "1", nil).ok(p)
		stopManager(a, syscall.SIGTERM, root)
	})
	for _, mode := range []string{"400", "422", "410", "expired-event", "eof", "truncated"} {
		t.Run("fallback-"+mode, func(t *testing.T) {
			a, r := start(t, " --list-page-size=1")
			switch mode {
			case "400":
				r.reject(400)
			case "422":
				r.reject(422)
			case "410":
				r.reject(410)
			default:
				r.sendEvent("ADDED", drift("discard", "1"))
				if mode == "expired-event" {
					r.sendEvent("ERROR", exchange{}.reject(410).response)
				} else if mode == "truncated" {
					io.WriteString(r.ResponseWriter, `{"type":"BOOKMARK","object":`)
				}
				close(r.done)
			}
			q := url.Values{"labelSelector": {selected}, "limit": {"1"}}
			page := personList("snapshot", ownerRoot("fresh"))
			page["metadata"].(object)["continue"] = "page+/="
			a.expect("GET", people, q).ok(page)
			q.Set("continue", "page+/=")
			a.expect("GET", people, q).ok(personList("snapshot"))
			stream := a.watch("snapshot")
			stream.sendEvent("MODIFIED", drift("fresh", "2"))
			a.patch("fresh", "2", object{key: "value-2"}).ok(drift("fresh", "2"))
			stopManager(a, syscall.SIGTERM, stream)
		})
	}
	t.Run("fallback-timeout", func(t *testing.T) {
		t.Parallel()
		// The production timer runs for ten seconds. Give it room to expire
		// independently of the fixture and of process startup under -race.
		q := startScriptedTimeout(t, binary, 30*time.Second, func(s *httptest.Server) ([]string, []string) {
			s.Start()
			return append([]string{"manager", strings.TrimPrefix(s.URL, "http://127.0.0.1:")}, strings.Fields(manager)...), nil
		})
		a := &reconcileAPI{queueAPI: q}
		a.discover(discovery, groupDiscovery, people)
		initial := a.expect("GET", people, query(selected))
		start := time.Now()
		initial.sendEvent("ADDED", drift("discard", "1"))
		select {
		case <-initial.Context().Done():
			checkDelay(t, start, 9*time.Second, 16*time.Second)
		case <-a.exited:
			t.Fatalf("exited without falling back: %s", a.output)
		case <-time.After(16 * time.Second):
			t.Fatal("initial watch was not cancelled")
		}
		a.page("").ok(personList("complete"))
		r := a.watch("complete")
		r.sendEvent("ADDED", drift("fresh", "2"))
		a.patch("fresh", "2", object{key: "value-2"}).ok(drift("fresh", "2"))
		stopManager(a, syscall.SIGTERM, r)
	})
	t.Run("transient-restart", func(t *testing.T) {
		t.Parallel()
		a, r := start(t, "")
		r.sendEvent("ADDED", drift("discard", "1"))
		begin := time.Now()
		r.sendEvent("ERROR", exchange{}.reject(503).response)
		close(r.done)
		next := a.expect("GET", people, query(selected))
		checkDelay(t, begin, 80*time.Millisecond, time.Second)
		next.ResponseWriter.Header().Set("Retry-After", "1")
		begin = time.Now()
		next.reject(429)
		last := a.expect("GET", people, query(selected))
		checkDelay(t, begin, 950*time.Millisecond, 2500*time.Millisecond)
		last.sendEvent("ADDED", drift("kai", "2"))
		syncRoot(last, "3")
		a.patch("kai", "2", object{key: "value-2"}).ok(drift("kai", "2"))
		stopManager(a, syscall.SIGTERM, last)
	})
	t.Run("cancel", func(t *testing.T) {
		a, r := start(t, "")
		r.sendEvent("ADDED", drift("kai", "1"))
		pending(a)
		stopManager(a, syscall.SIGTERM, r)
	})
	for mode, fail := range map[string]func(request){
		"unauthorized":    func(r request) { r.reject(401) },
		"forbidden":       func(r request) { r.reject(403) },
		"forbidden-event": func(r request) { r.ok(event("ERROR", exchange{}.reject(403).response)) },
		"wrong-error-kind": func(r request) {
			s := exchange{}.reject(410).response
			s["kind"] = "ConfigMap"
			r.ok(event("ERROR", s))
		},
		"malformed":    func(r request) { io.WriteString(r.ResponseWriter, `{"type":"ADDED","object":!}`); close(r.done) },
		"bad-bookmark": func(r request) { r.ok(event("BOOKMARK", boundary(personVersion, "Person", ""))) },
		"wrong-kind":   func(r request) { r.ok(event("ADDED", indexedConfig("site", "4"))) },
		"wrong-scope":  func(r request) { r.ok(event("ADDED", inNamespace("prod", ownerRoot("kai")))) },
		"duplicate-key": func(r request) {
			r.sendEvent("ADDED", drift("kai", "1"))
			r.sendEvent("ADDED", drift("kai", "2"))
			close(r.done)
		},
		"modified": func(r request) { r.ok(event("MODIFIED", drift("kai", "1"))) },
		"deleted":  func(r request) { r.ok(event("DELETED", ownerRoot("kai"))) },
	} {
		t.Run("fatal-"+mode, func(t *testing.T) {
			a, r := start(t, "")
			fail(r)
			a.finish(true)
		})
	}
	for name, flags := range map[string]string{
		"without-watch":   devController + " --cache --share-informers" + flag,
		"without-cache":   devController + " --watch --share-informers" + flag,
		"without-sharing": devController + informerFlags + flag,
		"duplicate":       manager + flag,
		"assigned":        devController + sharedFlags + flag + "=true",
	} {
		t.Run("invalid-"+name, func(t *testing.T) { startRuntime(t, binary, "manager", flags, false).finish(true) })
	}
}
