//go:build parity

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// The two namespaces deliberately reuse all names. Hold one Deployment
// read open, then use a different key in the same stream as a barrier.
// Once its read starts, every earlier Pod update has reached the queue.
func TestManagerOwnsIsolation(t *testing.T) {
	for _, binary := range []string{"reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			blocked, release := make(chan struct{}), make(chan struct{})
			syncing, synced := make(chan struct{}), make(chan struct{})
			progress := make(chan string, 8)
			watching := make(chan struct{})
			var mu sync.Mutex
			reads := map[string]int{}
			watches := map[string]int{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				send := json.NewEncoder(w).Encode
				path := r.URL.Path
				switch path {
				case "/apis/apps/v1":
					fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"apps/v1","resources":[{"name":"deployments","kind":"Deployment","namespaced":true},{"name":"replicasets","kind":"ReplicaSet","namespaced":true}]}`)
					return
				case "/api/v1":
					fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"pods","kind":"Pod","namespaced":true}]}`)
					return
				}
				_, tail, _ := strings.Cut(path, "/namespaces/")
				ns, rest, _ := strings.Cut(tail, "/")
				collection, name, _ := strings.Cut(rest, "/")
				kind := map[string]string{"deployments": "Deployment", "replicasets": "ReplicaSet", "pods": "Pod"}[collection]
				if r.Method != "GET" || kind == "" || (ns != "east" && ns != "west") || (name != "" && kind != "Deployment") {
					t.Errorf("unexpected %s %s", r.Method, r.URL)
					w.WriteHeader(400)
					return
				}
				version := "apps/v1"
				if kind == "Pod" {
					version = "v1"
				}
				item := func(key string, rv int) object {
					uid := ns + "-" + key + "-"
					meta := object{"name": key, "namespace": ns, "resourceVersion": fmt.Sprint(rv), "uid": uid + kind}
					if kind == "Deployment" {
						meta["labels"] = object{prefix + "enabled": "true"}
					} else {
						parent := map[string]string{"ReplicaSet": "Deployment", "Pod": "ReplicaSet"}[kind]
						meta["ownerReferences"] = []object{{"apiVersion": "apps/v1", "kind": parent, "name": key, "uid": uid + parent, "controller": true}}
					}
					return object{"kind": kind, "apiVersion": version, "metadata": meta}
				}
				if name != "" {
					key := ns + "/" + name
					mu.Lock()
					reads[key]++
					n := reads[key]
					mu.Unlock()
					// The initial ReplicaSet snapshot schedules one GET per owner.
					if n == 2 && key == "east/busy" {
						close(blocked)
						select {
						case <-release:
						case <-ctx.Done():
							return
						}
					} else if n > 1 {
						select {
						case progress <- key:
						case <-ctx.Done():
							return
						}
					}
					send(item(name, n))
					return
				}
				if r.URL.Query().Get("watch") != "true" {
					items := []object{}
					if kind != "Pod" {
						items = append(items, item("busy", 1), item("other", 1))
					} else if ns == "west" {
						close(syncing)
						select {
						case <-synced:
						case <-ctx.Done():
							return
						}
					}
					send(object{"kind": kind + "List", "apiVersion": version, "metadata": object{"resourceVersion": "10"}, "items": items})
					return
				}
				mu.Lock()
				watches[path]++
				if len(watches) == 6 && watches[path] == 1 {
					close(watching)
				}
				mu.Unlock()
				flush := w.(http.Flusher).Flush
				flush()
				if kind == "Pod" {
					select {
					case <-watching:
					case <-ctx.Done():
						return
					}
					if ns == "east" {
						send(object{"type": "ADDED", "object": item("busy", 11)})
						flush()
					}
					select {
					case <-blocked:
					case <-ctx.Done():
						return
					}
					if ns == "east" {
						for i := range 128 {
							send(object{"type": "MODIFIED", "object": item("busy", 12+i)})
						}
					}
					send(object{"type": "ADDED", "object": item("other", 141)})
					flush()
				}
				select {
				case <-r.Context().Done():
				case <-ctx.Done():
				}
			}))
			defer server.Close()
			var args []string
			for _, ns := range []string{"east", "west"} {
				args = append(args, "--controller="+ns+",apps/v1,Deployment,"+ns+",message", "--owns="+ns+",apps/v1,ReplicaSet", "--owns="+ns+",v1,Pod")
			}
			done, checkReady, stop := startOwnedManager(t, ctx, cancel, binary, server.URL, args)
			defer stop()
			select {
			case <-syncing:
			case err := <-done:
				t.Fatalf("early exit: %v", err)
			case <-ctx.Done():
				t.Fatal("no west Pod list")
			}
			checkReady(503)
			close(synced)
			next := func() string {
				t.Helper()
				select {
				case key := <-progress:
					return key
				case err := <-done:
					t.Fatalf("early exit: %v", err)
				case <-ctx.Done():
					t.Fatal("timed out waiting for independent reads")
				}
				return ""
			}
			seen := map[string]bool{}
			for range 2 {
				seen[next()] = true
			}
			if !seen["east/other"] || !seen["west/other"] {
				t.Fatalf("while busy: %v", seen)
			}
			checkReady(200)
			close(release)
			if key := next(); key != "east/busy" {
				t.Fatalf("expected a single follow-up read, got %s", key)
			}
			stop()
			mu.Lock()
			defer mu.Unlock()
			want := map[string]int{"east/busy": 3, "east/other": 2, "west/busy": 1, "west/other": 2}
			if !reflect.DeepEqual(reads, want) || len(watches) != 6 {
				t.Errorf("reads %v, watches %v", reads, watches)
			}
		})
	}
}

// The last level occupies bit 63 of the synchronization mask. Exercise
// every stream at once and expire only that level via HTTP status.
func TestManagerOwnsMaxDepth(t *testing.T) {
	testManagerDepth(t, false)
}

// A 65th independent stream must not get stuck behind 64 long-running
// watches. The second controller also maps the first one's deepest source.
func TestManagerInformerMultipleGroups(t *testing.T) {
	testManagerDepth(t, true)
}

func testManagerDepth(t *testing.T, shared bool) {
	t.Helper()
	for _, binary := range []string{"reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			const group = "lab.example/v1"
			args := []string{"--controller=deep," + group + ",Kind0,dev,message"}
			resources := []object{}
			count := 64
			if shared {
				count++
				args = append(args, "--share-informers", "--controller=extra,"+group+",Kind64,dev,message",
					"--map=extra,"+group+",Kind63,metadata.name,metadata.name")
			}
			for i := range count {
				kind := fmt.Sprintf("Kind%d", i)
				resources = append(resources, object{"kind": kind, "name": fmt.Sprintf("items%d", i), "namespaced": true})
				if i > 0 && i < 64 {
					args = append(args, "--owns=deep,"+group+","+kind)
				}
			}
			all, relisting := make(chan struct{}), make(chan struct{})
			resume, resumed := make(chan struct{}), make(chan struct{})
			var mu sync.Mutex
			open := map[string]bool{}
			var leaves int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				send := json.NewEncoder(w).Encode
				if r.URL.Path == "/apis/"+group {
					send(object{"kind": "APIResourceList", "groupVersion": group, "resources": resources})
					return
				}
				var i int
				if _, err := fmt.Sscanf(r.URL.Path, "/apis/"+group+"/namespaces/dev/items%d", &i); err != nil || i < 0 || i >= count || r.Method != "GET" {
					t.Errorf("unexpected %s %s", r.Method, r.URL)
					w.WriteHeader(400)
					return
				}
				if r.URL.Query().Get("watch") != "true" {
					rv := "first"
					if i == 63 {
						mu.Lock()
						leaves++
						n := leaves
						mu.Unlock()
						if n == 2 {
							close(relisting)
							select {
							case <-resume:
							case <-ctx.Done():
								return
							}
							rv = "second"
						} else if n != 1 {
							t.Error("unexpected extra leaf list")
							w.WriteHeader(400)
							return
						}
					}
					send(object{"apiVersion": group, "kind": fmt.Sprintf("Kind%dList", i), "metadata": object{"resourceVersion": rv}, "items": []object{}})
					return
				}
				if i == 63 && r.URL.Query().Get("resourceVersion") == "second" {
					close(resumed)
				} else {
					mu.Lock()
					if open[r.URL.Path] {
						mu.Unlock()
						t.Errorf("unexpected restart %s", r.URL)
						w.WriteHeader(400)
						return
					}
					open[r.URL.Path] = true
					if len(open) == count {
						close(all)
					}
					mu.Unlock()
					if i == 63 {
						select {
						case <-all:
						case <-ctx.Done():
							return
						}
						w.WriteHeader(410)
						send(object{"apiVersion": "v1", "kind": "Status", "status": "Failure", "reason": "Expired", "code": 410})
						return
					}
				}
				w.(http.Flusher).Flush()
				select {
				case <-ctx.Done():
				case <-r.Context().Done():
				}
			}))
			defer server.Close()
			done, checkReady, stop := startOwnedManager(t, ctx, cancel, binary, server.URL, args)
			defer stop()
			await := func(stage chan struct{}, code int) {
				t.Helper()
				select {
				case <-stage:
					checkReady(code)
				case err := <-done:
					t.Fatalf("early exit: %v", err)
				case <-ctx.Done():
					t.Fatalf("timed out waiting for readiness %d", code)
				}
			}
			await(relisting, 503)
			close(resume)
			await(resumed, 200)
		})
	}
}

func startOwnedManager(t *testing.T, ctx context.Context, cancel context.CancelFunc, binary, url string, controllers []string) (<-chan error, func(int), func()) {
	t.Helper()
	address, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	probe := address.Addr().String()
	address.Close()
	args := []string{"manager", strings.TrimPrefix(url, "http://127.0.0.1:"), "--watch", "--cache", "--workers=2", "--health-probe-bind-address=" + probe}
	cmd := exec.CommandContext(ctx, "../../.build/"+binary, append(args, controllers...)...)
	cmd.Env = []string{"PATH="}
	var log bytes.Buffer
	cmd.Stdout, cmd.Stderr = &log, &log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait(); close(done) }()
	checkReady := func(want int) {
		t.Helper()
		client := http.Client{Timeout: time.Second}
		defer client.CloseIdleConnections()
		// The dispatcher may still be applying a queued snapshot when
		// its producer opens the next HTTP request.
		deadline := time.Now().Add(time.Second)
		for {
			resp, err := client.Get("http://" + probe + "/readyz")
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("readyz: got %d, want %d", resp.StatusCode, want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	stop := sync.OnceFunc(func() {
		defer cancel()
		if t.Failed() {
			cancel()
		} else if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Error(err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(3 * time.Second):
			cancel()
			<-done
			t.Error("manager did not stop its watches")
		}
		if t.Failed() {
			t.Log(log.String())
		}
	})
	return done, checkReady, stop
}
