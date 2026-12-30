//go:build parity

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// Both workers learn the same name at runtime. There must be a single
// discovery/list/watch, including when both registrations race to start it.
// The final relist stays blocked until the manager cancels it on SIGTERM.
func TestManagerDynamicInformerSharing(t *testing.T) {
	for _, binary := range []string{"reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			const (
				roots     = "/api/v1/namespaces/dev/configmaps"
				secondary = "/apis/apps/v1/namespaces/dev/deployments"
			)
			root := object{"apiVersion": "v1", "kind": "ConfigMap", "metadata": object{
				"name": "report", "namespace": "dev", "uid": "report-id", "resourceVersion": "1",
				"labels":      object{prefix + "enabled": "true"},
				"annotations": object{prefix + "message": "keep", prefix + "owner": "keep"},
			}, "data": object{"source": "web"}}
			item := func(rv string) object {
				return object{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": object{
					"name": "web", "uid": "web-id", "namespace": "dev", "resourceVersion": rv,
				}, "spec": object{"message": "text-" + rv, "owner": "team-" + rv}}
			}
			start, listing, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
			rootWatch, secondaryWatch := make(chan struct{}), make(chan struct{})
			modify, expire, relisting := make(chan struct{}), make(chan struct{}), make(chan struct{})
			patches := make(chan object, 8)
			var mu sync.Mutex
			calls := map[string]int{}
			count := func(key string) int {
				mu.Lock()
				defer mu.Unlock()
				calls[key]++
				return calls[key]
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				send := json.NewEncoder(w).Encode
				flush := w.(http.Flusher).Flush
				wait := func(ch <-chan struct{}) bool {
					select {
					case <-ch:
						return true
					case <-r.Context().Done():
						return false
					case <-ctx.Done():
						return false
					}
				}
				path := r.URL.Path
				watch := r.URL.Query().Get("watch") == "true"
				key := r.Method + " " + path
				if watch {
					key += " watch"
				}
				n := count(key)
				switch {
				case path == "/api/v1" && n <= 2:
					fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true}]}`)
				case path == roots && !watch && n == 1:
					send(object{"apiVersion": "v1", "kind": "ConfigMapList", "metadata": object{"resourceVersion": "0"}, "items": []object{}})
				case path == roots && watch && n == 1:
					flush()
					close(rootWatch)
					if !wait(start) {
						return
					}
					send(object{"type": "ADDED", "object": root})
					flush()
					wait(nil)
				case path == "/apis/apps/v1" && n == 1:
					select {
					case <-start:
					default:
						t.Error("discovered before the first reference")
					}
					fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"apps/v1","resources":[{"name":"deployments","kind":"Deployment","namespaced":true}]}`)
				case path == secondary && !watch && n == 1:
					close(listing)
					if !wait(release) {
						return
					}
					send(object{"apiVersion": "apps/v1", "kind": "DeploymentList", "metadata": object{"resourceVersion": "10"}, "items": []object{item("10")}})
				case path == secondary && watch && n == 1:
					if r.URL.Query().Get("resourceVersion") != "10" {
						t.Errorf("wrong watch cursor %s", r.URL)
					}
					flush()
					close(secondaryWatch)
					if !wait(modify) {
						return
					}
					send(object{"type": "MODIFIED", "object": item("11")})
					flush()
					if !wait(expire) {
						return
					}
					send(object{"type": "ERROR", "object": object{"apiVersion": "v1", "kind": "Status", "status": "Failure", "reason": "Expired", "code": 410}})
					flush()
				case path == secondary && !watch && n == 2:
					select {
					case <-expire:
					default:
						t.Error("second list before expiration")
					}
					close(relisting)
					wait(nil)
				case path == roots+"/report" && r.Method == "GET":
					send(root)
				case path == roots+"/report" && r.Method == "PATCH":
					var body object
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
					}
					send(root)
					select {
					case patches <- body:
					case <-ctx.Done():
					}
				default:
					t.Errorf("unexpected request %s #%d", key, n)
					w.WriteHeader(400)
				}
			}))
			defer server.Close()
			done, ready, stop := startOwnedManager(t, ctx, cancel, binary, server.URL, []string{
				"--share-informers",
				"--controller=text,v1,ConfigMap,dev,message", "--watch-value=text,apps/v1,Deployment,data.source,spec.message",
				"--controller=team,v1,ConfigMap,dev,owner", "--watch-value=team,apps/v1,Deployment,data.source,spec.owner",
			})
			defer stop()
			await := func(ch <-chan struct{}, what string) {
				t.Helper()
				select {
				case <-ch:
				case err := <-done:
					t.Fatalf("exit before %s: %v", what, err)
				case <-ctx.Done():
					t.Fatalf("timeout before %s", what)
				}
			}
			expectBoth := func(rv string) {
				t.Helper()
				want := map[string]string{prefix + "message": "text-" + rv, prefix + "owner": "team-" + rv}
				for len(want) > 0 {
					select {
					case body := <-patches:
						matched := false
						for k, v := range want {
							if reflect.DeepEqual(body, object{"metadata": object{"resourceVersion": "1", "annotations": object{k: v}}}) {
								delete(want, k)
								matched = true
								break
							}
						}
						if !matched {
							t.Fatalf("unexpected patch %v, waiting for %v", body, want)
						}
					case err := <-done:
						t.Fatalf("exit waiting for %v: %v", want, err)
					case <-ctx.Done():
						t.Fatalf("timeout waiting for %v", want)
					}
				}
			}
			await(rootWatch, "root watch")
			ready(200)
			close(start)
			await(listing, "first dynamic list")
			ready(503)
			close(release)
			await(secondaryWatch, "secondary watch")
			expectBoth("10")
			ready(200)
			close(modify)
			expectBoth("11")
			close(expire)
			await(relisting, "dynamic relist")
			ready(503)
			stop()
			mu.Lock()
			defer mu.Unlock()
			if calls["GET /apis/apps/v1"] != 1 || calls["GET "+secondary+" watch"] != 1 || calls["GET "+roots+" watch"] != 1 || calls["GET "+roots+"/report"] < 3 {
				t.Errorf("unexpected shared request counts %v", calls)
			}
		})
	}
}

// Same GVK, root, UID and dependency name. The namespace alone separates
// the two streams. One held LIST must not block synchronization of the other.
func TestManagerDynamicInformerNamespaces(t *testing.T) {
	for _, binary := range []string{"reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			held, release := make(chan struct{}), make(chan struct{})
			repaired := make(chan string, 4)
			var once sync.Once
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				send := json.NewEncoder(w).Encode
				if r.URL.Path == "/api/v1" {
					fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true},{"name":"pods","kind":"Pod","namespaced":true}]}`)
					return
				}
				path, ok := strings.CutPrefix(r.URL.Path, "/api/v1/namespaces/")
				ns, tail, _ := strings.Cut(path, "/")
				if !ok || (ns != "east" && ns != "west") {
					t.Errorf("unexpected path %s", r.URL)
					w.WriteHeader(400)
					return
				}
				root := object{"apiVersion": "v1", "kind": "ConfigMap", "metadata": object{"name": "report", "namespace": ns, "uid": "r", "resourceVersion": "1", "labels": object{prefix + "enabled": "true"}}, "data": object{"pod": "web"}}
				switch tail {
				case "pods", "configmaps":
					if r.URL.Query().Get("watch") == "true" {
						w.(http.Flusher).Flush()
						select {
						case <-ctx.Done():
						case <-r.Context().Done():
						}
						return
					}
					item := root
					if tail == "pods" {
						if ns == "east" {
							once.Do(func() { close(held) })
							select {
							case <-release:
							case <-ctx.Done():
								return
							}
						}
						item = object{"apiVersion": "v1", "kind": "Pod", "metadata": object{"name": "web", "namespace": ns, "uid": "s", "resourceVersion": "2"}, "spec": object{"nodeName": "node-" + ns}}
					}
					send(object{"apiVersion": "v1", "kind": item["kind"].(string) + "List", "metadata": object{"resourceVersion": "3"}, "items": []object{item}})
				case "configmaps/report":
					if r.Method == "GET" {
						send(root)
						return
					}
					var body object
					want := object{"metadata": object{"resourceVersion": "1", "annotations": object{prefix + "message": "node-" + ns}}}
					if r.Method != "PATCH" || json.NewDecoder(r.Body).Decode(&body) != nil || !reflect.DeepEqual(body, want) {
						t.Errorf("%s unexpected %s %v", ns, r.Method, body)
					}
					send(root)
					select {
					case repaired <- ns:
					case <-ctx.Done():
					}
				default:
					t.Errorf("unexpected %s %s", r.Method, r.URL)
					w.WriteHeader(400)
				}
			}))
			defer server.Close()
			done, ready, stop := startOwnedManager(t, ctx, cancel, binary, server.URL, []string{
				"--share-informers",
				"--controller=east,v1,ConfigMap,east,message", "--watch-value=east,v1,Pod,data.pod,spec.nodeName",
				"--controller=west,v1,ConfigMap,west,message", "--watch-value=west,v1,Pod,data.pod,spec.nodeName",
			})
			defer stop()
			expect := func(ns string) {
				t.Helper()
				select {
				case got := <-repaired:
					if got != ns {
						t.Fatalf("got %s, expected %s", got, ns)
					}
				case err := <-done:
					t.Fatalf("early shutdown before %s repair: %v", ns, err)
				case <-ctx.Done():
					t.Fatalf("timed out waiting for %s", ns)
				}
			}
			select {
			case <-held:
			case err := <-done:
				t.Fatalf("exit before east LIST: %v", err)
			case <-ctx.Done():
				t.Fatal("missing east LIST")
			}
			expect("west")
			ready(503)
			close(release)
			expect("east")
			ready(200)
			stop()
		})
	}
}
