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

// Register a field on a live name watch, then another while the watch is
// relisting. Both the preceding snapshot and its replacement must be indexed.
// No extra discovery, list, watch or individual secondary GET is needed.
func TestManagerDynamicInformerFieldsShared(t *testing.T) {
	for _, binary := range []string{"reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			const core = "/api/v1/namespaces/dev/"
			const source = "/apis/apps/v1/namespaces/dev/deployments"
			type rootSpec struct {
				kind, name, policy string
				add                chan struct{}
			}
			roots := map[string]rootSpec{
				"configmaps": {"ConfigMap", "web", "--watch-value=configmaps,apps/v1,Deployment,metadata.name,spec.release", make(chan struct{})},
				"secrets":    {"Secret", "blue", "--watch-count=secrets,apps/v1,Deployment,spec.groups,metadata.name,active=yes", make(chan struct{})},
				"pods":       {"Pod", "api", "--watch-count=pods,apps/v1,Deployment,spec.groups,spec.group,name:metadata.name,match:spec.zone=spec.zone", make(chan struct{})},
				"services":   {"Service", "west", "--watch-count=services,apps/v1,Deployment,spec.zone,metadata.name", make(chan struct{})},
			}
			args := []string{"--share-informers"}
			resources := []object{}
			for _, collection := range []string{"configmaps", "secrets", "services", "pods"} {
				spec := roots[collection]
				args = append(args, "--controller="+collection+",v1,"+spec.kind+",dev,message", spec.policy)
				resources = append(resources, object{"kind": spec.kind, "name": collection, "namespaced": true})
			}
			root := func(spec rootSpec) object {
				obj := object{"apiVersion": "v1", "kind": spec.kind, "metadata": object{
					"name": spec.name, "namespace": "dev", "uid": spec.name + "-id", "resourceVersion": "1",
					"labels": object{prefix + "enabled": "true"}, "annotations": object{prefix + "message": "before", "keep": "yes"},
				}}
				if spec.kind == "Pod" {
					obj["spec"] = object{"group": "green", "zone": "west"}
				}
				return obj
			}
			item := func(name, rv, zone, active string, groups ...string) object {
				return object{"apiVersion": "apps/v1", "kind": "Deployment", "metadata": object{
					"name": name, "namespace": "dev", "uid": name + "-id", "resourceVersion": rv, "labels": object{"active": active},
				}, "spec": object{"release": "r" + rv, "groups": groups, "zone": zone}}
			}
			expire, relisting, resume, update := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
			patches := make(chan string, 16)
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
				switch path {
				case "/api/v1":
					send(object{"kind": "APIResourceList", "groupVersion": "v1", "resources": resources})
					return
				case "/apis/apps/v1":
					count("discovery")
					fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"apps/v1","resources":[{"name":"deployments","kind":"Deployment","namespaced":true}]}`)
					return
				case source:
					if r.Method != "GET" || r.URL.Query().Get("labelSelector") != "" || r.URL.Query().Get("fieldSelector") != "" {
						t.Errorf("expected unfiltered GET, got %s %s", r.Method, r.URL)
					}
					if watch {
						flush()
						switch count("watch") {
						case 1:
							if !wait(expire) {
								return
							}
							send(object{"type": "ERROR", "object": object{"kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": "Expired", "code": 410}})
						case 2:
							if !wait(update) {
								return
							}
							send(object{"type": "MODIFIED", "object": item("web", "5", "east", "yes", "blue", "blue")})
							flush()
							wait(nil)
						default:
							t.Error("extra secondary watch")
						}
						return
					}
					var items []object
					rv := "2"
					switch count("list") {
					case 1:
						items = []object{item("web", "1", "west", "yes", "blue", "blue"), item("api", "2", "east", "yes", "blue")}
					case 2:
						close(relisting)
						if !wait(resume) {
							return
						}
						rv = "4"
						items = []object{item("web", "3", "west", "yes", "red"), item("job", "4", "west", "no", "blue")}
					default:
						t.Error("extra secondary list")
					}
					send(object{"apiVersion": "apps/v1", "kind": "DeploymentList", "metadata": object{"resourceVersion": rv}, "items": items})
					return
				}
				collection, name, _ := strings.Cut(strings.TrimPrefix(path, core), "/")
				spec, ok := roots[collection]
				switch {
				case !ok || (name != "" && name != spec.name):
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(400)
				case watch:
					flush()
					if !wait(spec.add) {
						return
					}
					send(object{"type": "ADDED", "object": root(spec)})
					flush()
					wait(nil)
				case name == "":
					send(object{"kind": spec.kind + "List", "apiVersion": "v1", "metadata": object{"resourceVersion": "0"}, "items": []object{}})
				case r.Method == "GET":
					send(root(spec))
				case r.Method == "PATCH":
					var body object
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
					}
					meta, _ := body["metadata"].(object)
					annotations, _ := meta["annotations"].(object)
					value, valid := annotations[prefix+"message"].(string)
					want := object{"metadata": object{"resourceVersion": "1", "annotations": object{prefix + "message": value}}}
					if !valid || !reflect.DeepEqual(body, want) {
						t.Errorf("unexpected patch %v", body)
					}
					send(root(spec))
					select {
					case patches <- name + "=" + value:
					case <-ctx.Done():
					}
				default:
					t.Errorf("unexpected method %s", r.Method)
				}
			}))
			defer server.Close()
			done, ready, stop := startOwnedManager(t, ctx, cancel, binary, server.URL, args)
			defer stop()
			expect := func(values ...string) {
				t.Helper()
				want := map[string]bool{}
				for _, key := range values {
					want[key] = true
				}
				for len(want) > 0 {
					select {
					case got := <-patches:
						if !want[got] {
							t.Fatalf("unexpected %q waiting for %v", got, want)
						}
						delete(want, got)
					case err := <-done:
						t.Fatalf("exit before %v: %v", want, err)
					case <-ctx.Done():
						t.Fatalf("timeout before %v", want)
					}
				}
			}
			close(roots["configmaps"].add)
			expect("web=r1")
			close(roots["secrets"].add)
			expect("blue=2")
			close(expire)
			select {
			case <-relisting:
			case err := <-done:
				t.Fatalf("exit before relist: %v", err)
			case <-ctx.Done():
				t.Fatal("missing relist")
			}
			ready(503)
			close(roots["services"].add)
			expect("west=1")
			// A single root joins the running stream via names and two
			// fields during the relist. Its name matches only the old list.
			close(roots["pods"].add)
			expect("api=2")
			close(resume)
			expect("web=r3", "blue=0", "west=2", "api=2")
			ready(200)
			close(update)
			expect("web=r5", "blue=1", "west=1", "api=1")
			stop()
			mu.Lock()
			defer mu.Unlock()
			if calls["discovery"] != 1 || calls["list"] != 2 || calls["watch"] != 2 {
				t.Errorf("unexpected secondary traffic %v", calls)
			}
		})
	}
}
