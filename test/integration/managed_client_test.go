//go:build offline

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
)

const managedClientRow = `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"first","namespace":"dev","uid":"one","resourceVersion":"3"},"data":{"value":"original"}}`

func TestManagedClientFactory(t *testing.T) {
	for _, host := range []string{"upstream", "bloodclient", "bloodclient-timed"} {
		t.Run(host, func(t *testing.T) {
			const base = "/api/v1/namespaces/dev/configmaps"
			var mu sync.Mutex
			calls := []string{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == "GET" && r.URL.Path == "/api/v1" {
					fmt.Fprint(w, `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true,"verbs":["get","list","patch"]}]}`)
					return
				}
				q := r.URL.Query()
				row := func(name string) string {
					return strings.ReplaceAll(strings.ReplaceAll(managedClientRow, `"one"`, `"uid-`+name+`"`), `"first"`, `"`+name+`"`)
				}
				name := strings.TrimPrefix(r.URL.Path, base+"/")
				mu.Lock()
				defer mu.Unlock()
				switch {
				case r.Method == "GET" && r.URL.Path == base && len(q) == 0:
					calls = append(calls, "list")
					fmt.Fprintf(w, `{"apiVersion":"v1","kind":"ConfigMapList","metadata":{"resourceVersion":"4"},"items":[%s,%s]}`, row("first"), row("second"))
				case (name == "first" || name == "second") && r.Method == "GET" && len(q) == 0:
					calls = append(calls, "get:"+name)
					fmt.Fprint(w, row(name))
				case (name == "first" || name == "second") && r.Method == "PATCH":
					body, _ := io.ReadAll(r.Body)
					var patch map[string]map[string]string
					if json.Unmarshal(body, &patch) != nil || patch["data"]["value"] != "desired" || len(q) != 2 || q.Get("dryRun") != "All" || r.Header.Get("Content-Type") != string(types.MergePatchType) {
						t.Errorf("patch %q %+v, %s", body, q, r.Header.Get("Content-Type"))
					}
					calls = append(calls, "patch:"+name+":"+q.Get("fieldManager"))
					fmt.Fprint(w, strings.ReplaceAll(row(name), "original", "desired"))
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			if host == "upstream" {
				upstreamManagedClient(t, &rest.Config{Host: server.URL, QPS: -1}, "dev")
			} else {
				ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--managed-client", strings.TrimPrefix(server.URL, "http://127.0.0.1:"))
				cmd.Stdin = strings.NewReader(host)
				cmd.Env = []string{"PATH=", "HOME=" + t.TempDir()}
				if output, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("managed client: %v %s", err, output)
				}
			}
			mu.Lock()
			defer mu.Unlock()
			slices.Sort(calls)
			if !slices.Equal(calls, []string{"get:first", "get:second", "list", "patch:first:managed operator", "patch:second:explicit"}) {
				t.Fatalf("calls: %v", calls)
			}
		})
	}
}
