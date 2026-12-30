//go:build podnode

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"reflect"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// A separate Blood package defines its own policy without changing the runtime or sample CLI.
func TestPodNode(t *testing.T) {
	const pods = "/api/v1/namespaces/dev/pods"
	const pod = `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"web","namespace":"dev","resourceVersion":"42","labels":{"mirror.blood.dev/enabled":"true"}},"spec":{"nodeName":"node-a","containers":[{"name":"web"}]}}`
	// This policy explicitly returns a terminal error for malformed input.
	// It must retire just this key, even with isolation disabled.
	const malformed = `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"broken","namespace":"dev","resourceVersion":"41","labels":{"mirror.blood.dev/enabled":"true"}},"spec":{"nodeName":123}}`
	var count atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch count.Add(1) {
		case 1:
			if r.Method != "GET" || r.URL.Path != "/api/v1" {
				t.Errorf("unexpected discovery %s %s", r.Method, r.URL)
			}
			w.Write([]byte(`{"groupVersion":"v1","kind":"APIResourceList","resources":[{"kind":"Pod","name":"pods","namespaced":true}]}`))
		case 2:
			if r.Method != "GET" || r.URL.Path != pods || r.URL.Query().Get("labelSelector") != "mirror.blood.dev/enabled=true" {
				t.Errorf("unexpected list %s %s", r.Method, r.URL)
			}
			w.Write([]byte(`{"apiVersion":"v1","kind":"PodList","items":[` + malformed + "," + pod + `]}`))
		case 3:
			if r.Method != "PATCH" || r.URL.Path != pods+"/web" || r.Header.Get("Content-Type") != "application/merge-patch+json" {
				t.Errorf("unexpected write %s %s", r.Method, r.URL)
			}
			var got any
			want := map[string]any{"metadata": map[string]any{"resourceVersion": "42", "annotations": map[string]any{"mirror.blood.dev/node": "node-a"}}}
			if err := json.NewDecoder(r.Body).Decode(&got); err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("patch %v, want %v (%v)", got, want, err)
			}
			w.Write([]byte(pod))
		default:
			t.Errorf("unexpected extra request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "../../.build/podnode", strings.TrimPrefix(server.URL, "http://127.0.0.1:"), "dev")
	cmd.Env = []string{"PATH="}
	if out, err := cmd.CombinedOutput(); err != nil || count.Load() != 3 {
		t.Fatalf("podnode made %d calls: %v %s", count.Load(), err, out)
	}
}

// A handwritten mapper can extract names from a list of nested objects.
// The same ConfigMap is mounted twice. Only one Pod should be read, once.
func TestPodNodeConfigMapping(t *testing.T) {
	const (
		pods     = "/api/v1/namespaces/dev/pods"
		configs  = "/api/v1/namespaces/dev/configmaps"
		meta     = `"namespace":"dev","labels":{"mirror.blood.dev/enabled":"true"}`
		web      = `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"web","uid":"web-id","resourceVersion":"1",` + meta + `},"spec":{"volumes":[{"name":"tmp","emptyDir":{}},{"name":"a","configMap":{"name":"other"}},{"name":"b","configMap":{"name":"settings"}},{"name":"c","configMap":{"name":"settings"}}]}}`
		other    = `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"worker","uid":"worker-id","resourceVersion":"2",` + meta + `},"spec":{"volumes":[{"name":"data","configMap":{"name":"elsewhere"}}]}}`
		assigned = `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"web","uid":"web-id","resourceVersion":"6",` + meta + `},"spec":{"nodeName":"node-b"}}`
	)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	patched := make(chan struct{}, 1)
	var gets, writes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		path := r.URL.Path
		switch {
		case path == "/api/v1":
			io.WriteString(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"pods","kind":"Pod","namespaced":true},{"name":"configmaps","kind":"ConfigMap","namespaced":true}]}`)
		case (path == pods || path == configs) && r.URL.Query().Get("watch") == "true":
			if path == configs {
				io.WriteString(w, `{"type":"ADDED","object":{"kind":"ConfigMap","apiVersion":"v1","metadata":{"namespace":"dev","name":"settings","uid":"cfg","resourceVersion":"5"}}}`)
			}
			w.(http.Flusher).Flush()
			select {
			case <-ctx.Done():
			case <-r.Context().Done():
			}
		case path == pods:
			io.WriteString(w, `{"apiVersion":"v1","kind":"PodList","metadata":{"resourceVersion":"3"},"items":[`+web+","+other+`]}`)
		case path == configs:
			io.WriteString(w, `{"apiVersion":"v1","kind":"ConfigMapList","metadata":{"resourceVersion":"4"},"items":[]}`)
		case path == pods+"/web" && r.Method == "GET":
			gets.Add(1)
			io.WriteString(w, assigned)
		case path == pods+"/web" && r.Method == "PATCH":
			writes.Add(1)
			var patch any
			want := map[string]any{"metadata": map[string]any{"resourceVersion": "6", "annotations": map[string]any{"mirror.blood.dev/node": "node-b"}}}
			if err := json.NewDecoder(r.Body).Decode(&patch); err != nil || !reflect.DeepEqual(patch, want) {
				t.Errorf("unexpected patch %v: %v", patch, err)
			}
			io.WriteString(w, assigned)
			select {
			case patched <- struct{}{}:
			default:
			}
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL)
			w.WriteHeader(400)
		}
	}))
	defer server.Close()
	cmd := exec.CommandContext(ctx, "../../.build/podnode", strings.TrimPrefix(server.URL, "http://127.0.0.1:"), "dev", "--watch-configmaps")
	cmd.Env = []string{"PATH="}
	var log bytes.Buffer
	cmd.Stderr = &log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		t.Fatalf("exited before mapped repair: %v %s", err, log.String())
	case <-patched:
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Error(err)
	}
	if err := <-done; err != nil || gets.Load() != 1 || writes.Load() != 1 {
		t.Errorf("mapped reads %d, writes %d, exit %v: %s", gets.Load(), writes.Load(), err, log.String())
	}
}
