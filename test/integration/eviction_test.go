//go:build parity

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// Keep the root watches alive across more distinct secondary scopes than
// the manager can hold at once. The server acknowledges each cancellation
// through the request context, so there is no timing-based quiet period.
func TestManagerDynamicInformerEviction(t *testing.T) {
	for _, binary := range []string{"reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			const scopes = 34
			const core = "/api/v1/namespaces/"
			const apps = "/apis/apps/v1/namespaces/"
			const first = "n0/configmaps"
			const peer = "n0/secrets"
			args := []string{"--share-informers"}
			roots := map[string]chan object{}
			register := func(id, ns, kind, collection string) {
				roots[ns+"/"+collection] = make(chan object, 1)
				args = append(args, "--controller="+id+",v1,"+kind+","+ns+",message",
					"--watch-value="+id+",apps/v1,Deployment,data.ref,spec.value")
			}
			for i := range scopes {
				ns := fmt.Sprintf("n%d", i)
				register(ns, ns, "ConfigMap", "configmaps")
			}
			register("peer", "n0", "Secret", "secrets")
			root := func(path, rv, ref string) object {
				ns, collection, _ := strings.Cut(path, "/")
				kind := "ConfigMap"
				if collection == "secrets" {
					kind = "Secret"
				}
				return object{"kind": kind, "apiVersion": "v1", "metadata": object{
					"name": "report", "namespace": ns, "resourceVersion": rv, "uid": kind + "-id",
					"labels": object{prefix + "enabled": "true"}, "annotations": object{prefix + "message": "before", "keep": "true"},
				}, "data": object{"ref": ref}}
			}
			deployment := func(ns, rv string) object {
				return object{"kind": "Deployment", "apiVersion": "apps/v1",
					"metadata": object{"name": "web", "namespace": ns, "resourceVersion": rv, "uid": "web-id"},
					"spec":     object{"value": ns + "-" + rv}}
			}
			opened, closed, patched := make(chan string, 64), make(chan string, 64), make(chan string, 64)
			firstWatch := make(chan object, 1)
			var mu sync.Mutex
			counts := map[string]int{}
			count := func(key string) int {
				mu.Lock()
				defer mu.Unlock()
				counts[key]++
				return counts[key]
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				send := json.NewEncoder(w).Encode
				path := r.URL.Path
				watch := r.URL.Query().Get("watch") == "true"
				stream := func(ch <-chan object, label string) {
					flush := w.(http.Flusher).Flush
					flush()
					opened <- label
					for {
						select {
						case event := <-ch:
							send(event)
							flush()
							if event["type"] == "ERROR" {
								return
							}
						case <-r.Context().Done():
							if ch == nil {
								closed <- label
							}
							return
						case <-ctx.Done():
							return
						}
					}
				}
				switch path {
				case "/api/v1":
					fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true},{"name":"secrets","kind":"Secret","namespaced":true}]}`)
					return
				case "/apis/apps/v1":
					count("discovery")
					fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"apps/v1","resources":[{"name":"deployments","kind":"Deployment","namespaced":true}]}`)
					return
				}
				if tail, ok := strings.CutPrefix(path, core); ok {
					key, named := strings.CutSuffix(tail, "/report")
					ch, ok := roots[key]
					if !ok {
						t.Errorf("unknown root %s", key)
						w.WriteHeader(400)
						return
					}
					switch {
					case named && r.Method == "PATCH":
						var body struct {
							Metadata struct {
								Annotations     map[string]any
								ResourceVersion string
							}
						}
						if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
							t.Error(err)
						}
						annotations := body.Metadata.Annotations
						v, exists := annotations[prefix+"message"]
						if !exists || len(annotations) != 1 {
							t.Errorf("wrong patch %v", annotations)
						}
						send(root(key, body.Metadata.ResourceVersion, "web"))
						patched <- fmt.Sprintf("%s=%v", key, v)
					case named && r.Method == "GET":
						send(root(key, "1", "web"))
					case watch:
						stream(ch, key)
					default:
						send(object{"kind": root(key, "1", "web")["kind"].(string) + "List", "apiVersion": "v1", "metadata": object{"resourceVersion": "0"}, "items": []object{}})
					}
					return
				}
				if tail, ok := strings.CutPrefix(path, apps); ok && r.Method == "GET" {
					ns, ok := strings.CutSuffix(tail, "/deployments")
					if !ok {
						t.Errorf("unexpected secondary request %s", path)
						w.WriteHeader(400)
						return
					}
					if watch {
						if ns == "n0" && count("n0-watch") == 1 {
							stream(firstWatch, ns)
						} else {
							stream(nil, ns)
						}
						return
					}
					n := count(ns)
					if ns == "n0" && n == 2 {
						opened <- "relist"
						select {
						case <-r.Context().Done():
							closed <- "relist"
						case <-ctx.Done():
						}
						return
					}
					rv := fmt.Sprint(n)
					send(object{"kind": "DeploymentList", "apiVersion": "apps/v1", "metadata": object{"resourceVersion": rv}, "items": []object{deployment(ns, rv)}})
					return
				}
				t.Errorf("unexpected %s %s", r.Method, path)
				w.WriteHeader(400)
			}))
			defer server.Close()
			done, ready, stop := startOwnedManager(t, ctx, cancel, binary, server.URL, args)
			defer stop()
			read := func(ch <-chan string, what string) string {
				t.Helper()
				select {
				case got := <-ch:
					return got
				case err := <-done:
					t.Fatalf("exit before %s: %v", what, err)
				case <-ctx.Done():
					t.Fatalf("timeout before %s", what)
				}
				return ""
			}
			expect := func(ch <-chan string, want string) {
				t.Helper()
				if got := read(ch, want); got != want {
					t.Fatalf("got %q, want %q", got, want)
				}
			}
			event := func(key, verb, rv, ref string) {
				t.Helper()
				select {
				case roots[key] <- object{"type": verb, "object": root(key, rv, ref)}:
				case <-ctx.Done():
					t.Fatalf("blocked sending %s to %s", verb, key)
				}
			}
			started := map[string]bool{}
			for range roots {
				started[read(opened, "root watch")] = true
			}
			if len(started) != len(roots) {
				t.Fatalf("unexpected root streams %v", started)
			}
			ready(200)
			event(first, "ADDED", "1", "web")
			expect(opened, "n0")
			expect(patched, first+"=n0-1")
			event(peer, "ADDED", "1", "web")
			expect(patched, peer+"=n0-1")
			event(first, "MODIFIED", "2", "")
			expect(patched, first+"=<nil>")
			firstWatch <- object{"type": "MODIFIED", "object": deployment("n0", "2")}
			expect(patched, peer+"=n0-2")
			firstWatch <- object{"type": "ERROR", "object": object{"kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": "Expired", "code": 410}}
			expect(opened, "relist")
			ready(503)
			event(peer, "DELETED", "2", "web")
			expect(closed, "relist")
			ready(200)
			for i := 1; i < scopes; i++ {
				ns := fmt.Sprintf("n%d", i)
				key := ns + "/configmaps"
				event(key, "ADDED", "1", "web")
				expect(opened, ns)
				expect(patched, key+"="+ns+"-1")
				event(key, "DELETED", "2", "web")
				expect(closed, ns)
			}
			event(first, "MODIFIED", "3", "web")
			expect(opened, "n0")
			expect(patched, first+"=n0-3")
			ready(200)
			stop()
			mu.Lock()
			defer mu.Unlock()
			if counts["discovery"] != scopes+1 || counts["n0"] != 3 || counts["n0-watch"] != 2 {
				t.Errorf("expected a fresh discovery, list and watch after eviction: %v", counts)
			}
		})
	}
}
