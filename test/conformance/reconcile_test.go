package conformance

import (
	"crypto/tls"
	"io"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	personArgs    = "lab.example/v1 Person --namespace=dev"
	personVersion = "lab.example/v1"
	ownerKey      = "mirror.blood.dev/owner"
)

type reconcileAPI struct {
	*queueAPI
	root, token string
}

func startReconcile(t *testing.T, binary, args string, secure bool) *reconcileAPI {
	return startRuntime(t, binary, "reconcile", args, secure)
}

func startRuntime(t *testing.T, binary, command, args string, secure bool) *reconcileAPI {
	a := &reconcileAPI{}
	a.queueAPI = startScripted(t, binary, func(s *httptest.Server) []string {
		flags := strings.Fields(args)
		if secure {
			cert, ca := clientChain(t, "127.0.0.1")
			s.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
			s.StartTLS()
			a.token = "local-reconcile.test-token"
			file := filepath.Join(t.TempDir(), "token")
			if err := os.WriteFile(file, []byte(a.token+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			flags = append(flags, ca, "--token-file="+file)
		} else {
			s.Start()
		}
		return append([]string{command, strings.TrimPrefix(s.URL, "http://127.0.0.1:")}, flags...)
	})
	return a
}

func (a *reconcileAPI) expect(method, path string, query url.Values) request {
	a.t.Helper()
	r := a.next(exchange{method: method, path: path})
	a.checkRequest(r, query)
	return r
}

func (a *reconcileAPI) checkRequest(r request, query url.Values) {
	a.t.Helper()
	if r.URL.Query().Encode() != query.Encode() {
		a.t.Fatalf("unexpected query %s, want %s", r.URL, query.Encode())
	}
	if a.token != "" && r.Request.Header.Get("Authorization") != "Bearer "+a.token {
		a.t.Fatal("missing or incorrect bearer authentication")
	}
}

func (a *reconcileAPI) discover(path, resources, root string) {
	a.root = root
	r := a.expect("GET", path, nil)
	io.WriteString(r.ResponseWriter, resources)
	close(r.done)
}

func (r request) ok(body object)  { r.reply(exchange{status: 200, response: body}) }
func (r request) reject(code int) { r.reply(exchange{}.reject(code)) }

func (a *reconcileAPI) page(cursor string) request {
	query := url.Values{"labelSelector": {label + "=true"}}
	if cursor != "" {
		query.Set("continue", cursor)
	}
	return a.expect("GET", a.root, query)
}

func (a *reconcileAPI) watch(rv string) request {
	return a.expect("GET", a.root, url.Values{"labelSelector": {label + "=true"}, "watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {rv}})
}

func (a *reconcileAPI) get(name string) request { return a.expect("GET", a.root+"/"+name, nil) }
func (a *reconcileAPI) patch(name, rv string, annotations any) request {
	r := a.expect("PATCH", a.root+"/"+name, nil)
	checkPatch(a.t, r.Request, object{"metadata": object{"resourceVersion": rv, "annotations": annotations}})
	return r
}

func personObject(name, rv string, spec, annotations object) object {
	meta := object{"namespace": "dev", "name": name, "resourceVersion": rv, "labels": object{label: "true"}}
	if annotations != nil {
		meta["annotations"] = annotations
	}
	return object{"apiVersion": personVersion, "kind": "Person", "metadata": meta, "spec": spec}
}

// A CRD may declare a custom listKind unrelated to its singular kind.
func personList(rv string, items ...object) object {
	body := snapshot(rv, items...).response
	body["apiVersion"], body["kind"] = personVersion, "Roster"
	return body
}

func TestReconcile(t *testing.T) {
	binary := clientBinary(t)
	start := func(t *testing.T, flags string, secure bool) *reconcileAPI {
		a := startReconcile(t, binary, personArgs+" "+flags, secure)
		a.discover("/apis/lab.example/v1", groupDiscovery, people)
		return a
	}
	stale := personObject("kai", "1", object{"message": "stale"}, nil)
	fresh := personObject("kai", "3", object{"message": "new", "owner": "team"}, object{"keep": "value"})
	done := personObject("kai", "4", object{"message": "new", "owner": "team"}, object{key: "new", "keep": "value"})
	t.Run("live", func(t *testing.T) {
		a := start(t, "", false)
		a.page("").ok(personList("2", stale))
		a.get("kai").ok(fresh)
		a.patch("kai", "3", object{key: "new"}).ok(done)
		a.finish(false)
	})
	for _, mode := range []string{"explicit", "implicit", "foreign-kind", "foreign-version"} {
		t.Run("core-configmap-"+mode, func(t *testing.T) {
			a := startReconcile(t, binary, "v1 ConfigMap --namespace=dev --cache", false)
			a.discover("/api/v1", coreDiscovery, "/api/v1/namespaces/dev/configmaps")
			cm := configMap("a", "9", "from data", nil)
			cm["metadata"].(object)["namespace"] = "dev"
			switch mode {
			case "implicit": // Typed list items may omit GVK inside v1/ConfigMapList.
				delete(cm, "apiVersion")
				delete(cm, "kind")
			case "foreign-kind":
				cm["kind"] = "Secret"
			case "foreign-version":
				cm["apiVersion"] = "foreign.example/v1"
			}
			a.page("").ok(snapshot("10", cm).response)
			fail := strings.HasPrefix(mode, "foreign-")
			if !fail {
				cm["apiVersion"], cm["kind"] = "v1", "ConfigMap"
				a.patch("a", "9", object{key: "from data"}).ok(cm)
			}
			a.finish(fail)
		})
	}
	t.Run("cluster-scope", func(t *testing.T) {
		a := startReconcile(t, binary, "v1 Namespace --controller=owner", false)
		a.discover("/api/v1", coreDiscovery, "/api/v1/namespaces")
		ns := object{"apiVersion": "v1", "kind": "Namespace", "metadata": object{"name": "dev", "resourceVersion": "1", "labels": object{label: "true"}}, "spec": object{"owner": "team"}}
		a.page("").ok(object{"apiVersion": "v1", "kind": "NamespaceList", "metadata": object{"resourceVersion": "2"}, "items": []object{ns}})
		a.get("dev").ok(ns)
		a.patch("dev", "1", object{ownerKey: "team"}).ok(ns)
		a.finish(false)
	})
	for name, tc := range map[string]struct {
		flags        string
		spec, actual object
		want         any
	}{
		"merged":       {"--controller=owner --controller=message", object{"message": "hi", "owner": "team"}, nil, object{key: "hi", ownerKey: "team"}},
		"owner-only":   {"--controller=owner", object{"message": 42, "owner": "team"}, nil, object{ownerKey: "team"}},
		"absent":       {"", object{}, object{key: "old"}, nil},
		"null":         {"", object{"message": nil}, object{key: "old", "keep": "value"}, object{key: nil}},
		"empty-string": {"", object{"message": ""}, nil, object{key: ""}},
	} {
		t.Run(name, func(t *testing.T) {
			a := start(t, "--cache "+tc.flags, false)
			cm := personObject("kai", "1", tc.spec, tc.actual)
			a.page("").ok(personList("2", cm))
			a.patch("kai", "1", tc.want).ok(cm)
			a.finish(false)
		})
	}
	t.Run("skip", func(t *testing.T) {
		a := start(t, "--cache", false)
		disabled := personObject("off", "1", object{"message": "x"}, nil)
		delete(disabled["metadata"].(object), "labels")
		deleting := personObject("gone", "2", object{"message": "x"}, nil)
		deleting["metadata"].(object)["deletionTimestamp"] = "2025-01-02T03:04:05Z"
		a.page("").ok(personList("5", disabled, deleting, done))
		a.finish(false)
	})
	for mode, flags := range map[string]string{"cached": "--cache", "live": ""} {
		t.Run("retry-"+mode, func(t *testing.T) {
			a := start(t, flags, false)
			a.page("").ok(personList("2", stale))
			if flags == "" {
				a.get("kai").ok(stale)
			}
			a.patch("kai", "1", object{key: "stale"}).reject(409)
			a.get("kai").ok(fresh)
			a.patch("kai", "3", object{key: "new"}).ok(done)
			a.finish(false)
		})
		t.Run("invalid-source-"+mode, func(t *testing.T) {
			a := start(t, "--controller=message --controller=owner "+flags, false)
			bad := personObject("kai", "1", object{"message": "ok", "owner": 42}, nil)
			if flags == "" {
				a.page("").ok(personList("2", stale))
				a.get("kai").ok(bad)
			} else {
				a.page("").ok(personList("2", bad))
			}
			a.finish(true)
		})
	}
	t.Run("not-found", func(t *testing.T) {
		a := start(t, "", false)
		a.page("").ok(personList("2", stale, personObject("other", "1", object{}, nil)))
		a.get("kai").ok(stale)
		a.patch("kai", "1", object{key: "stale"}).reject(404)
		a.get("other").reject(404)
		a.finish(false)
	})
	const cursor = "opaque+/?&="
	for _, mode := range []string{"pages", "changed-version", "repeated-token"} {
		t.Run(mode, func(t *testing.T) {
			a := start(t, "--cache --watch", false)
			page := personList("5", stale)
			page["metadata"].(object)["continue"] = cursor
			a.page("").ok(page)
			second := personObject("other", "3", object{"message": "next"}, nil)
			next := personList("5", second)
			switch mode {
			case "changed-version":
				next["metadata"].(object)["resourceVersion"] = "6"
			case "repeated-token":
				next["metadata"].(object)["continue"] = cursor
			}
			a.page(cursor).ok(next)
			if mode == "pages" {
				a.patch("kai", "1", object{key: "stale"}).ok(stale)
				a.patch("other", "3", object{key: "next"}).ok(second)
				a.watch("5").reject(403)
			}
			a.finish(true)
		})
	}
	t.Run("watch-workers", func(t *testing.T) {
		a := start(t, "--watch --workers=2", false)
		a.page("").ok(personList("2"))
		stream := a.watch("2")
		stream.sendEvent("ADDED", fresh)
		first := a.get("kai")
		stream.sendEvent("MODIFIED", personObject("other", "4", object{}, nil))
		a.get("other").reject(404) // A second worker runs while the first is blocked.
		first.ok(fresh)
		a.patch("kai", "3", object{key: "new"}).ok(done)
		stream.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"resourceVersion": cursor}})
		close(stream.done)
		a.watch(cursor).reject(403)
		a.finish(true)
	})
	t.Run("watch-truncated", func(t *testing.T) {
		a := start(t, "--watch", false)
		a.page("").ok(personList("2"))
		stream := a.watch("2")
		stream.sendEvent("BOOKMARK", object{"apiVersion": personVersion, "kind": "Person", "metadata": object{"resourceVersion": cursor}})
		// A partial event at EOF cannot advance the last complete cursor.
		io.WriteString(stream.ResponseWriter, `{"type":"ADDED","object":{"metadata":`)
		close(stream.done)
		a.watch(cursor).reject(403)
		a.finish(true)
	})
	t.Run("tls-watch", func(t *testing.T) {
		a := start(t, "--cache --watch", true)
		a.page("").ok(personList("2"))
		stream := a.watch("2")
		stream.sendEvent("ADDED", fresh)
		a.patch("kai", "3", object{key: "new"}).reject(409)
		// The retry must run while the authenticated watch stays open and idle.
		a.get("kai").ok(personObject("kai", "4", object{"message": "latest"}, nil))
		a.patch("kai", "4", object{key: "latest"}).ok(personObject("kai", "5", object{"message": "latest"}, object{key: "latest"}))
		close(stream.done)
		a.watch("3").reject(403)
		a.finish(true)
	})
	for _, mode := range []string{"expired-http", "expired-event"} {
		t.Run(mode, func(t *testing.T) {
			a := start(t, "--cache --watch", false)
			a.page("").ok(personList("2"))
			stream := a.watch("2")
			if mode == "expired-http" {
				stream.reject(410)
			} else {
				stream.sendEvent("ERROR", exchange{}.reject(410).response)
				close(stream.done)
			}
			a.page("").ok(personList("5", fresh))
			a.patch("kai", "3", object{key: "new"}).ok(done)
			a.watch("5").reject(403)
			a.finish(true)
		})
	}
	for name, modify := range map[string]func(object){
		"wrong-kind":  func(v object) { v["kind"] = "Someone" },
		"wrong-api":   func(v object) { v["apiVersion"] = "other/v1" },
		"wrong-scope": func(v object) { v["metadata"].(object)["namespace"] = "other" },
		"bad-key":     func(v object) { v["metadata"].(object)["name"] = ".." },
		"missing-rv":  func(v object) { delete(v["metadata"].(object), "resourceVersion") },
	} {
		bad := personObject("kai", "3", object{"message": "unsafe"}, nil)
		modify(bad)
		t.Run("list-"+name, func(t *testing.T) {
			a := start(t, "--cache", false)
			a.page("").ok(personList("4", bad))
			a.finish(true)
		})
		t.Run("get-"+name, func(t *testing.T) {
			a := start(t, "", false)
			a.page("").ok(personList("2", stale))
			a.get("kai").ok(bad)
			a.finish(true)
		})
		t.Run("watch-"+name, func(t *testing.T) {
			a := start(t, "--watch --cache", false)
			a.page("").ok(personList("2"))
			stream := a.watch("2")
			stream.sendEvent("ADDED", bad)
			close(stream.done)
			a.finish(true)
		})
	}
	t.Run("wrong-list-version", func(t *testing.T) {
		a := start(t, "--cache", false)
		page := personList("2", stale)
		page["apiVersion"] = "foreign.example/v1"
		a.page("").ok(page)
		a.finish(true)
	})
	t.Run("missing-get-identity", func(t *testing.T) {
		a := start(t, "", false)
		a.page("").ok(personList("2", stale))
		bad := personObject("kai", "3", object{"message": "unsafe"}, nil)
		delete(bad, "kind")
		a.get("kai").ok(bad)
		a.finish(true)
	})
	t.Run("missing-watch-identity", func(t *testing.T) {
		a := start(t, "--watch", false)
		a.page("").ok(personList("2"))
		stream := a.watch("2")
		stream.sendEvent("BOOKMARK", object{"metadata": object{"resourceVersion": "3"}})
		close(stream.done)
		a.finish(true)
	})
	t.Run("different-name", func(t *testing.T) {
		a := start(t, "", false)
		a.page("").ok(personList("2", stale))
		a.get("kai").ok(personObject("other", "3", object{"message": "unsafe"}, nil))
		a.finish(true)
	})
	t.Run("missing-namespace", func(t *testing.T) {
		a := startReconcile(t, binary, "lab.example/v1 Person", false)
		a.discover("/apis/lab.example/v1", groupDiscovery, people)
		a.finish(true)
	})
	t.Run("cluster-namespace", func(t *testing.T) {
		a := startReconcile(t, binary, "v1 Namespace --namespace=dev", false)
		a.discover("/api/v1", coreDiscovery, "/api/v1/namespaces")
		a.finish(true)
	})
	for _, flag := range []string{"--workers=0", "--workers=33", "--cache --cache", "--watch --watch", "--controller=missing", "--controller=owner --controller=owner", "--name=kai"} {
		t.Run("invalid-"+flag, func(t *testing.T) {
			startReconcile(t, binary, personArgs+" "+flag, false).finish(true)
		})
	}
}
