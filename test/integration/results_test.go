//go:build parity

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Verify both timed and event-driven follow-ups while the root watch is
// waiting for response headers. A second key fails permanently. The worker
// must remain available throughout, including after a retryable failure.
func TestReconcileResultsManager(t *testing.T) {
	for _, binary := range []string{"reference", controllerLab} {
		for _, trigger := range []string{"timer", "child"} {
			t.Run(binary+"/"+trigger, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				metrics, err := net.Listen("tcp4", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				address := metrics.Addr().String()
				metrics.Close()
				const root = "/api/v1/namespaces/dev/configmaps"
				const pods = "/api/v1/namespaces/dev/pods"
				rootWatch, childWatch := make(chan struct{}), make(chan struct{})
				observed := make(chan struct{})
				var reads, patches, failures atomic.Int32
				item := func(name, rv string, converged bool) object {
					meta := object{"name": name, "namespace": "dev", "uid": name + "-id", "resourceVersion": rv, "labels": object{prefix + "enabled": "true"}}
					if converged {
						meta["annotations"] = object{prefix + "message": "value"}
					}
					return object{"apiVersion": "v1", "kind": "ConfigMap", "metadata": meta, "data": object{"message": "value"}}
				}
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					send := json.NewEncoder(w).Encode
					path := r.URL.Path
					watch := r.URL.Query().Get("watch") == "true"
					switch {
					case path == "/api/v1":
						fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true},{"name":"pods","kind":"Pod","namespaced":true}]}`)
					case watch && (path == root || path == pods):
						if path == root {
							close(rootWatch)
						} else {
							close(childWatch)
							if trigger == "child" {
								select {
								case <-rootWatch:
								case <-ctx.Done():
									return
								}
								ref := object{"apiVersion": "v1", "kind": "ConfigMap", "uid": "good-id", "name": "good", "controller": true}
								meta := object{"name": "owned", "namespace": "dev", "uid": "pod-id", "resourceVersion": "11", "ownerReferences": []object{ref}}
								send(object{"type": "ADDED", "object": object{"apiVersion": "v1", "kind": "Pod", "metadata": meta}})
								w.(http.Flusher).Flush()
							}
						}
						select {
						case <-r.Context().Done():
						case <-ctx.Done():
						}
					case path == root:
						send(object{"apiVersion": "v1", "kind": "ConfigMapList", "metadata": object{"resourceVersion": "10"}, "items": []object{item("bad", "1", false), item("good", "1", false)}})
					case path == pods:
						send(object{"apiVersion": "v1", "kind": "PodList", "metadata": object{"resourceVersion": "10"}, "items": []object{}})
					case path == root+"/bad" && r.Method == "PATCH":
						failures.Add(1)
						w.WriteHeader(403)
						send(object{"kind": "Status", "apiVersion": "v1", "status": "Failure", "code": 403, "reason": "Forbidden"})
					case path == root+"/good" && r.Method == "PATCH":
						if patches.Add(1) == 1 {
							w.WriteHeader(409)
							send(object{"kind": "Status", "apiVersion": "v1", "status": "Failure", "code": 409, "reason": "Conflict"})
						} else {
							send(item("good", "3", true))
						}
					case path == root+"/good" && r.Method == "GET":
						switch reads.Add(1) {
						case 1:
							send(item("good", "2", false))
						case 2:
							select {
							case <-rootWatch:
							default:
								t.Error("follow-up ran before the root watch opened")
							}
							select {
							case <-childWatch:
							default:
								t.Error("follow-up ran before the child watch opened")
							}
							send(item("good", "3", trigger == "timer"))
							close(observed)
						default:
							t.Error("unexpected extra GET")
							w.WriteHeader(400)
						}
					default:
						t.Errorf("unexpected %s %s", r.Method, r.URL)
						w.WriteHeader(400)
					}
				}))
				defer server.Close()
				delay := "250"
				wantPatches := int32(2)
				if trigger == "child" {
					delay = "60000"
					wantPatches++
				}
				args := []string{"--controller=sample,v1,ConfigMap,dev,message", "--owns=sample,v1,Pod",
					"--verify-after-ms=" + delay, "--isolate-errors", "--retry-base-ms=10", "--max-attempts=2", "--metrics-bind-address=" + address}
				done, _, stop := startOwnedManager(t, ctx, cancel, binary, server.URL, args)
				defer stop()
				select {
				case <-observed:
				case err := <-done:
					t.Fatalf("early exit: %v", err)
				case <-ctx.Done():
					t.Fatal("no follow-up while watch headers were withheld")
				}
				client := http.Client{Timeout: time.Second}
				defer client.CloseIdleConnections()
				// The follow-up is a successful attempt. Only the conflict
				// counts as a retry. The isolated 403 still counts as an error.
				want := []string{
					`mirror_reconcile_total{controller="sample",result="success"} 2`,
					`mirror_reconcile_total{controller="sample",result="error"} 2`,
					`mirror_retries_total{controller="sample"} 1`,
					`mirror_active_workers{controller="sample"} 0`,
					fmt.Sprintf(`mirror_patches_total{controller="sample"} %d`, wantPatches-1),
				}
				until := time.Now().Add(2 * time.Second)
				for {
					resp, err := client.Get("http://" + address + "/metrics")
					if err != nil {
						t.Fatal(err)
					}
					data, err := io.ReadAll(resp.Body)
					resp.Body.Close()
					if err != nil {
						t.Fatal(err)
					}
					matched := true
					for _, line := range want {
						matched = matched && strings.Contains(string(data), line+"\n")
					}
					if matched {
						break
					}
					if time.Now().After(until) {
						t.Fatalf("expected %v, got %s", want, data)
					}
					time.Sleep(10 * time.Millisecond)
				}
				// In the child case another one-minute timer is pending.
				stop()
				if failures.Load() != 1 || reads.Load() != 2 || patches.Load() != wantPatches {
					t.Fatalf("bad key attempts=%d, good GETs=%d, good PATCH attempts=%d", failures.Load(), reads.Load(), patches.Load())
				}
			})
		}
	}
}
