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

// A Pod is an owned child, an event mapped by node name, and a filtered
// root. Only the first two subscriptions can share. Hold the owner worker
// open to prove the other controller can repair its own key independently.
func TestManagerInformerSubscriptions(t *testing.T) {
	for _, binary := range []string{"reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			const (
				pods     = "/api/v1/namespaces/dev/pods"
				configs  = "/api/v1/namespaces/dev/configmaps"
				sets     = "/apis/apps/v1/namespaces/dev/replicasets"
				selector = prefix + "enabled=true"
			)
			root := func(kind, name string) object {
				meta := object{"name": name, "namespace": "dev", "uid": name + "-id", "resourceVersion": "1", "labels": object{prefix + "enabled": "true"}}
				if kind == "ReplicaSet" {
					return object{"apiVersion": "apps/v1", "kind": kind, "metadata": meta}
				}
				return object{"apiVersion": "v1", "kind": kind, "metadata": meta, "data": object{"node": "node-a"}}
			}
			owner, config := root("ReplicaSet", "web"), root("ConfigMap", "settings")
			ref := object{"apiVersion": "apps/v1", "kind": "ReplicaSet", "controller": true, "name": "web", "uid": "web-id"}
			pod := func(rv int) object {
				meta := object{"name": "web-1", "namespace": "dev", "uid": "pod-id", "resourceVersion": fmt.Sprint(rv), "ownerReferences": []object{ref}}
				return object{"apiVersion": "v1", "kind": "Pod", "metadata": meta, "spec": object{"nodeName": "node-a"}}
			}
			var mu sync.Mutex
			calls := map[string]int{}
			count := func(key string) int {
				mu.Lock()
				defer mu.Unlock()
				calls[key]++
				return calls[key]
			}
			blocked, release := make(chan struct{}), make(chan struct{})
			patches, followup := make(chan struct{}, 2), make(chan struct{})
			sendUpdate := make(chan struct{})
			watchStarted := make(chan struct{}, 4)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				send := json.NewEncoder(w).Encode
				path := r.URL.Path
				switch path {
				case "/api/v1":
					fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true},{"name":"pods","kind":"Pod","namespaced":true}]}`)
					return
				case "/apis/apps/v1":
					fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"apps/v1","resources":[{"name":"replicasets","kind":"ReplicaSet","namespaced":true}]}`)
					return
				case sets + "/web":
					if r.Method != "GET" {
						t.Errorf("unexpected owner write: %s", r.Method)
						w.WriteHeader(400)
						return
					}
					switch count("owner") {
					case 1:
						close(blocked)
						select {
						case <-release:
						case <-ctx.Done():
							return
						}
					case 2:
						close(followup)
					default:
						t.Error("extra owner read")
					}
					send(owner)
					return
				case configs + "/settings":
					switch r.Method {
					case "GET":
						n := count("get")
						current := root("ConfigMap", "settings")
						current["metadata"].(object)["resourceVersion"] = fmt.Sprint(n + 1)
						current["data"].(object)["message"] = fmt.Sprintf("event-%d", n)
						send(current)
					case "PATCH":
						n := count("patch")
						var body object
						want := object{"metadata": object{"resourceVersion": fmt.Sprint(n + 1), "annotations": object{prefix + "message": fmt.Sprintf("event-%d", n)}}}
						if err := json.NewDecoder(r.Body).Decode(&body); err != nil || !reflect.DeepEqual(body, want) {
							t.Errorf("patch %v, want %v", body, want)
						}
						send(config)
						select {
						case patches <- struct{}{}:
						case <-ctx.Done():
						}
					default:
						t.Errorf("unexpected %s on settings", r.Method)
						w.WriteHeader(400)
					}
					return
				}
				filter := r.URL.Query().Get("labelSelector")
				if r.Method != "GET" || (path != pods && path != configs && path != sets) || (filter != selector && !(path == pods && filter == "")) {
					t.Errorf("unexpected %s %s", r.Method, r.URL)
					w.WriteHeader(400)
					return
				}
				key := path
				if filter != "" {
					key += ":filtered"
				}
				if r.URL.Query().Get("watch") != "true" {
					if count("list "+key) > 1 {
						t.Errorf("duplicate list %s", key)
						w.WriteHeader(400)
						return
					}
					version, kind, items := "v1", "PodList", []object{}
					switch path {
					case configs:
						kind, items = "ConfigMapList", []object{config}
					case sets:
						version, kind, items = "apps/v1", "ReplicaSetList", []object{owner}
					}
					send(object{"apiVersion": version, "kind": kind, "metadata": object{"resourceVersion": "rv-" + key}, "items": items})
					return
				}
				if count("watch "+key) > 1 || r.URL.Query().Get("resourceVersion") != "rv-"+key {
					t.Errorf("duplicate watch or wrong cursor %s", r.URL)
					w.WriteHeader(400)
					return
				}
				flush := w.(http.Flusher).Flush
				flush()
				watchStarted <- struct{}{}
				if key == pods {
					send(object{"type": "ADDED", "object": pod(2)})
					flush()
					select {
					case <-sendUpdate:
					case <-ctx.Done():
						return
					}
					send(object{"type": "MODIFIED", "object": pod(3)})
					flush()
				}
				select {
				case <-r.Context().Done():
				case <-ctx.Done():
				}
			}))
			defer server.Close()
			args := []string{"--share-informers",
				"--controller=owned,apps/v1,ReplicaSet,dev,message", "--owns=owned,v1,Pod",
				"--controller=mapped,v1,ConfigMap,dev,message", "--map=mapped,v1,Pod,spec.nodeName,data.node",
				"--controller=filtered,v1,Pod,dev,owner"}
			done, checkReady, stop := startOwnedManager(t, ctx, cancel, binary, server.URL, args)
			defer stop()
			await := func(ch <-chan struct{}, what string) {
				t.Helper()
				select {
				case <-ch:
				case err := <-done:
					t.Fatalf("exit before %s: %v", what, err)
				case <-ctx.Done():
					t.Fatalf("timeout waiting for %s", what)
				}
			}
			for range 4 {
				await(watchStarted, "four distinct watches")
			}
			await(blocked, "owner read")
			await(patches, "first mapped repair")
			checkReady(200)
			close(sendUpdate)
			await(patches, "second mapped repair")
			close(release)
			await(followup, "owner follow-up")
			stop()
			mu.Lock()
			defer mu.Unlock()
			if calls["owner"] != 2 || calls["get"] != 2 || calls["patch"] != 2 || len(calls) != 11 {
				t.Errorf("unexpected calls %v", calls)
			}
		})
	}
}
