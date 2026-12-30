//go:build parity

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// Hold a single Event request while the manager repairs more objects than
// the recorder can buffer. Neither workers nor a sibling recorder may stall.
func TestManagerObservabilityBackpressure(t *testing.T) {
	for _, binary := range []string{"reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			const burst = 96
			held, release := make(chan struct{}), make(chan struct{})
			var repairs, posts atomic.Int32
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			address := listener.Addr().String()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.URL.Path == "/api/v1":
					fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true}]}`)
					return
				case r.Method == "POST":
					io.Copy(io.Discard, r.Body)
					switch r.URL.Path {
					case "/apis/events.k8s.io/v1/namespaces/busy/events":
						if posts.Add(1) == 1 {
							close(held)
							select {
							case <-release:
								w.WriteHeader(403)
							case <-r.Context().Done():
							}
							return
						}
					case "/apis/events.k8s.io/v1/namespaces/quiet/events":
					default:
						t.Errorf("unknown event target %s", r.URL)
					}
				case r.Method == "PATCH":
					io.Copy(io.Discard, r.Body)
					// Ensure the first POST is in flight before more than one
					// repair can complete, even on a single-core runner.
					if repairs.Add(1) > 1 {
						select {
						case <-held:
						case <-r.Context().Done():
							return
						}
					}
				case r.Method == "GET" && r.URL.Query().Get("watch") == "true":
					w.(http.Flusher).Flush()
					<-r.Context().Done()
					return
				case r.Method == "GET" && strings.HasSuffix(r.URL.Path, "/configmaps"):
					ns, n := "busy", burst
					if strings.Contains(r.URL.Path, "/quiet/") {
						ns, n = "quiet", 1
						select {
						case <-held:
						case <-r.Context().Done():
							return
						}
					}
					items := make([]object, n)
					for i := range n {
						items[i] = object{"apiVersion": "v1", "kind": "ConfigMap", "metadata": object{"name": fmt.Sprintf("obj-%d", i), "uid": fmt.Sprintf("uid-%d", i), "namespace": ns, "resourceVersion": "42", "labels": object{prefix + "enabled": "true"}}, "data": object{"message": "sensitive-input"}}
					}
					json.NewEncoder(w).Encode(object{"kind": "ConfigMapList", "apiVersion": "v1", "items": items, "metadata": object{"resourceVersion": "43"}})
					return
				default:
					t.Errorf("unexpected %s %s", r.Method, r.URL)
					w.WriteHeader(400)
					return
				}
				fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Success"}`)
			}))
			defer server.Close()
			listener.Close()
			cmd := exec.CommandContext(ctx, "../../.build/"+binary, "manager", strings.TrimPrefix(server.URL, "http://127.0.0.1:"),
				"--watch", "--cache", "--workers=4", "--metrics-bind-address="+address, "--record-events",
				"--controller=busy,v1,ConfigMap,busy,message", "--controller=quiet,v1,ConfigMap,quiet,message")
			cmd.Env = []string{"PATH="}
			var log bytes.Buffer
			cmd.Stdout, cmd.Stderr = &log, &log
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				if t.Failed() {
					cancel()
				} else if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
					t.Error(err)
				}
				if err := cmd.Wait(); err != nil {
					t.Errorf("manager: %v %s", err, log.String())
				}
			}()
			select {
			case <-held:
			case <-time.After(4 * time.Second):
				t.Fatal("no Event submitted")
			}
			client := http.Client{Timeout: time.Second}
			defer client.CloseIdleConnections()
			await := func(samples ...string) {
				t.Helper()
				deadline := time.Now().Add(4 * time.Second)
				for {
					resp, err := client.Get("http://" + address + "/metrics")
					if err != nil {
						t.Fatal(err)
					}
					data, err := io.ReadAll(resp.Body)
					resp.Body.Close()
					if err != nil || resp.StatusCode != 200 || bytes.Contains(data, []byte("sensitive-input")) {
						t.Fatalf("bad scrape: %d %v", resp.StatusCode, err)
					}
					match := true
					for _, sample := range samples {
						if !bytes.Contains(data, []byte(sample+"\n")) {
							match = false
							break
						}
					}
					if match {
						return
					}
					if time.Now().After(deadline) {
						t.Fatalf("missing samples %v in %s", samples, data)
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
			await(`mirror_patches_total{controller="busy"} 96`, `mirror_active_workers{controller="busy"} 0`,
				`mirror_events_total{controller="busy",result="dropped"} 31`, `mirror_events_total{controller="quiet",result="sent"} 1`)
			close(release)
			await(`mirror_events_total{controller="busy",result="failed"} 1`, `mirror_events_total{controller="busy",result="sent"} 64`)
			if repairs.Load() != burst+1 || posts.Load() != 65 {
				t.Errorf("unexpected repairs=%d busy events=%d", repairs.Load(), posts.Load())
			}
		})
	}
}

// Scrape the maximum registration count during discovery, before any worker
// starts. The response is larger than a typical single socket read.
func TestManagerObservabilityAllRegistrations(t *testing.T) {
	for _, binary := range []string{"reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			probe, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			address := probe.Addr().String()
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			var checked atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v1" || checked.Swap(true) {
					t.Errorf("unexpected discovery %s", r.URL)
				}
				w.WriteHeader(403)
				client := http.Client{Timeout: 2 * time.Second}
				defer client.CloseIdleConnections()
				resp, err := client.Get("http://" + address + "/metrics")
				if err != nil {
					t.Error(err)
					return
				}
				defer resp.Body.Close()
				data, err := io.ReadAll(resp.Body)
				if err != nil || resp.StatusCode != 200 {
					t.Errorf("metrics response: %s %v", resp.Status, err)
					return
				}
				for i := range 64 {
					sample := fmt.Sprintf("mirror_controller_ready{controller=\"team-%d\"} 0\n", i)
					if bytes.Count(data, []byte(sample)) != 1 {
						t.Errorf("missing or duplicate %q", sample)
						break
					}
				}
				if bytes.Count(data, []byte("mirror_events_total{")) != 3*64 {
					t.Error("incomplete Event counters")
				}
			}))
			probe.Close()
			args := []string{"manager", strings.TrimPrefix(server.URL, "http://127.0.0.1:"), "--metrics-bind-address=" + address}
			for i := range 64 {
				args = append(args, fmt.Sprintf("--controller=team-%d,v1,ConfigMap,team-%d,message", i, i))
			}
			cmd := exec.CommandContext(ctx, "../../.build/"+binary, args...)
			cmd.Env = []string{"PATH="}
			out, err := cmd.CombinedOutput()
			server.Close()
			if err == nil || ctx.Err() != nil || !checked.Load() || !bytes.Contains(out, []byte("403")) {
				t.Fatalf("expected discovery denial after a scrape, got %v %s", err, out)
			}
		})
	}
}
