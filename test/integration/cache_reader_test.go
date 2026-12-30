//go:build parity

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"time"
)

// Two controllers index different fields of the same unfiltered Pod feed.
// Delay one root GET across a watch event. Its first reconciliation must see
// the new index even though the work was scheduled from the initial list.
func TestManagerCacheReaderSharedIndexes(t *testing.T) {
	for _, binary := range []string{"reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			const base = "/api/v1/namespaces/dev/"
			root := func(kind string) object {
				return object{"apiVersion": "v1", "kind": kind, "metadata": object{
					"name": "target", "namespace": "dev", "uid": "uid-" + kind, "resourceVersion": "1",
					"labels": object{prefix + "enabled": "true"},
				}}
			}
			pod := func(rv, node, active string) object {
				return object{"apiVersion": "v1", "kind": "Pod", "metadata": object{
					"name": "worker", "uid": "worker-id", "namespace": "dev", "resourceVersion": rv,
					"labels": object{"active": active},
				}, "spec": object{"nodeName": node, "schedulerName": "target"}}
			}
			blocked, release, update := make(chan struct{}), make(chan struct{}), make(chan struct{})
			patches := make(chan string, 8)
			var mu sync.Mutex
			calls := map[string]int{}
			count := func(key string) int {
				mu.Lock()
				defer mu.Unlock()
				calls[key]++
				return calls[key]
			}
			kinds := map[string]string{base + "configmaps": "ConfigMap", base + "secrets": "Secret", base + "pods": "Pod"}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				send := json.NewEncoder(w).Encode
				path := r.URL.Path
				if path == "/api/v1" {
					fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true},{"name":"secrets","kind":"Secret","namespaced":true},{"name":"pods","kind":"Pod","namespaced":true}]}`)
					return
				}
				if kind := kinds[path]; kind != "" && r.Method == "GET" {
					query := r.URL.Query()
					watch := query.Get("watch") == "true"
					if count(fmt.Sprintf("%s/%t", kind, watch)) > 1 {
						t.Errorf("duplicate list or watch %s", r.URL)
						w.WriteHeader(400)
						return
					}
					if kind == "Pod" && (query.Get("labelSelector") != "" || query.Get("fieldSelector") != "") {
						t.Errorf("local query leaked to shared list/watch %s", r.URL)
					}
					if !watch {
						item := root(kind)
						if kind == "Pod" {
							item = pod("1", "target", "no")
						}
						send(object{"apiVersion": "v1", "kind": kind + "List", "metadata": object{"resourceVersion": "1"}, "items": []object{item}})
						return
					}
					flush := w.(http.Flusher).Flush
					flush()
					if kind == "Pod" {
						select {
						case <-update:
						case <-ctx.Done():
							return
						}
						send(object{"type": "MODIFIED", "object": pod("2", "elsewhere", "yes")})
						flush()
					}
					select {
					case <-r.Context().Done():
					case <-ctx.Done():
					}
					return
				}
				if path == base+"configmaps/target" || path == base+"secrets/target" {
					kind := "Secret"
					if path == base+"configmaps/target" {
						kind = "ConfigMap"
					}
					switch r.Method {
					case "GET":
						if count("get "+kind) == 1 && kind == "ConfigMap" {
							close(blocked)
							select {
							case <-release:
							case <-ctx.Done():
								return
							}
						}
						send(root(kind))
						return
					case "PATCH":
						n := count("patch " + kind)
						value := "0"
						if kind == "Secret" && n == 2 {
							value = "1"
						}
						want := object{"metadata": object{"resourceVersion": "1", "annotations": object{prefix + "message": value}}}
						var body object
						if err := json.NewDecoder(r.Body).Decode(&body); err != nil || !reflect.DeepEqual(body, want) {
							t.Errorf("%s patch %v, want %v", kind, body, want)
						}
						send(root(kind))
						select {
						case patches <- kind:
						case <-ctx.Done():
						}
						return
					}
				}
				t.Errorf("unexpected %s %s", r.Method, r.URL)
				w.WriteHeader(400)
			}))
			defer server.Close()
			done, ready, stop := startOwnedManager(t, ctx, cancel, binary, server.URL, []string{
				"--share-informers",
				"--controller=nodes,v1,ConfigMap,dev,message", "--cache-count=nodes,v1,Pod,spec.nodeName,metadata.name",
				"--controller=schedulers,v1,Secret,dev,message", "--cache-count=schedulers,v1,Pod,spec.schedulerName,metadata.name,active=yes",
			})
			defer stop()
			await := func(kind string) {
				t.Helper()
				select {
				case got := <-patches:
					if got != kind {
						t.Fatalf("got %s patch, want %s", got, kind)
					}
				case err := <-done:
					t.Fatalf("early exit: %v", err)
				case <-ctx.Done():
					t.Fatalf("timed out waiting for %s patch", kind)
				}
			}
			await("Secret")
			select {
			case <-blocked:
			case <-ctx.Done():
				t.Fatal("missing initial ConfigMap GET")
			}
			ready(200)
			close(update)
			await("Secret")
			close(release)
			await("ConfigMap")
			stop()
			mu.Lock()
			defer mu.Unlock()
			if calls["Pod/true"] != 1 || calls["Pod/false"] != 1 || calls["patch Secret"] != 2 {
				t.Errorf("unexpected calls %v", calls)
			}
		})
	}
}
