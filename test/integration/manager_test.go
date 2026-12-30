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
	"os/exec"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// Give every controller the same object keys and hold all initial lists
// until every namespace is active. Each policy must patch only its own field.
func TestManagerIsolation(t *testing.T) {
	for _, binary := range []string{"reference", controllerLab} {
		t.Run(binary, func(t *testing.T) {
			const controllers, keys = 8, 32
			ready := make(chan struct{})
			lists := make(map[string]object)
			expect := make(map[string]object)
			var flags []string
			for i := range controllers {
				ns := fmt.Sprintf("team-%d", i)
				policy := []string{"owner", "message"}[i%2]
				flags = append(flags, "--controller="+ns+",v1,ConfigMap,"+ns+","+policy)
				root := "/api/v1/namespaces/" + ns + "/configmaps"
				var items []object
				for j := range keys {
					name := fmt.Sprintf("key-%d", j)
					version := fmt.Sprintf("%d-%d", i, j)
					data := object{"message": "msg-" + version, "owner": "user-" + version}
					meta := object{"name": name, "namespace": ns, "resourceVersion": version, "labels": object{prefix + "enabled": "true"}}
					items = append(items, object{"apiVersion": "v1", "kind": "ConfigMap", "metadata": meta, "data": data})
					expect[root+"/"+name] = object{"metadata": object{"resourceVersion": version, "annotations": object{prefix + policy: data[policy]}}}
				}
				lists[root] = object{"apiVersion": "v1", "kind": "ConfigMapList", "metadata": object{"resourceVersion": "1"}, "items": items}
			}

			var mu sync.Mutex
			var checkProbe sync.Once
			probe, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			address := probe.Addr().String()
			var partial net.Conn
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == "GET" && r.URL.Path == "/api/v1" {
					fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true}]}`)
					return
				}
				mu.Lock()
				if page, ok := lists[r.URL.Path]; ok && r.Method == "GET" {
					delete(lists, r.URL.Path)
					if len(lists) == 0 {
						close(ready)
					}
					mu.Unlock()
					select {
					case <-ready:
						json.NewEncoder(w).Encode(page)
					case <-ctx.Done():
					case <-r.Context().Done():
					}
					return
				}
				want, ok := expect[r.URL.Path]
				delete(expect, r.URL.Path)
				mu.Unlock()
				var got object
				if !ok || r.Method != "PATCH" || json.NewDecoder(r.Body).Decode(&got) != nil || !reflect.DeepEqual(got, want) {
					t.Errorf("unexpected %s %s, patch %v, want %v", r.Method, r.URL, got, want)
					w.WriteHeader(400)
					return
				}
				// Stall one probe during active writes. Another client must still
				// receive a reply, and one-shot shutdown must close the stalled one.
				checkProbe.Do(func() {
					conn, err := net.DialTimeout("tcp4", address, time.Second)
					if err != nil {
						t.Error(err)
						return
					}
					partial = conn
					if _, err := io.WriteString(conn, "GET /readyz HTTP/1.1\r\nHost: "); err != nil {
						t.Error(err)
						return
					}
					client := http.Client{Timeout: time.Second}
					defer client.CloseIdleConnections()
					resp, err := client.Get("http://" + address + "/healthz")
					if err != nil {
						t.Error(err)
						return
					}
					defer resp.Body.Close()
					body, err := io.ReadAll(resp.Body)
					if err != nil || resp.StatusCode != 200 || string(body) != "ok\n" {
						t.Errorf("health probe: %s %q %v", resp.Status, body, err)
					}
				})
				fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Success"}`)
			}))
			probe.Close()
			args := append([]string{"manager", strings.TrimPrefix(server.URL, "http://127.0.0.1:"), "--cache", "--workers=2", "--health-probe-bind-address=" + address}, flags...)
			cmd := exec.CommandContext(ctx, "../../.build/"+binary, args...)
			cmd.Env = []string{"PATH="}
			out, err := cmd.CombinedOutput()
			cancel()
			server.Close()
			if partial != nil {
				defer partial.Close()
				partial.SetReadDeadline(time.Now().Add(time.Second))
				if n, err := partial.Read(make([]byte, 1)); n != 0 || err != io.EOF {
					t.Errorf("unfinished probe did not close cleanly: %d bytes, %v", n, err)
				}
			}
			if err != nil || len(lists) != 0 || len(expect) != 0 {
				t.Fatalf("missing %d lists, %d patches: %v %s", len(lists), len(expect), err, out)
			}
		})
	}
}
