//go:build stream

package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Each invocation runs the external application with a blank environment.
// A single process has to retain the selected config across both workers.
func streamCommand(t *testing.T, path, input string) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "../../.build/stream", "--kubeconfig="+path)
	cmd.Env = []string{"PATH=", "HOME=" + filepath.Dir(path)}
	cmd.Stdin = strings.NewReader(input)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("stream did not drain: %v", ctx.Err())
	}
	return out, err
}

func TestStreamClientPool(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config")
	ca, issue := rotationIssuer(t)
	leaf := issue(t)
	pair, err := tls.X509KeyPair(leaf.cert, leaf.key)
	checkAPI(t, err)
	var mu sync.Mutex
	calls := map[string]int{}
	sessions := map[string]int{}
	const prefix = "/api/v1/namespaces/dev/configmaps/"
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 || r.Header.Get("Authorization") != "Bearer local-fixture" || r.URL.RawQuery != "" {
			t.Errorf("wrong protocol, query or authorization")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		op := r.Method + " " + r.URL.Path
		mu.Lock()
		calls[op]++
		sessions[r.RemoteAddr]++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if op == "GET /api/v1" {
			// A callback that opens the YAML again cannot continue.
			if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
				t.Error(err)
			}
			fmt.Fprint(w, `{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","kind":"ConfigMap","namespaced":true,"verbs":["get","patch"]}]}`)
			return
		}
		if !strings.HasPrefix(r.URL.Path, prefix) {
			t.Errorf("unexpected request %s", op)
			w.WriteHeader(404)
			return
		}
		name := strings.TrimPrefix(r.URL.Path, prefix)
		if r.Method == "GET" {
			switch name {
			case "gone", "denied", "busy":
				code := map[string]int{"gone": 404, "denied": 403, "busy": 503}[name]
				reason := map[string]string{"gone": "NotFound", "denied": "Forbidden", "busy": "ServiceUnavailable"}[name]
				w.WriteHeader(code)
				fmt.Fprintf(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":%q,"code":%d,"details":{"name":%q,"kind":"configmaps"}}`, reason, code, name)
			default:
				// No data key exists yet. The binary field must stay out of the delta.
				fmt.Fprintf(w, `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":%q,"namespace":"dev","uid":"a","resourceVersion":"17"},"binaryData":{"keep":"AA=="}}`, name)
			}
			return
		}
		body, err := io.ReadAll(r.Body)
		want := fmt.Sprintf(`{"metadata":{"resourceVersion":"17"},"data":{"shard-%s":"ready"}}`, strings.TrimPrefix(name, "target-"))
		if err != nil || r.Method != "PATCH" || r.Header.Get("Content-Type") != "application/merge-patch+json" || !bytes.Equal(body, []byte(want)) {
			t.Errorf("unexpected %s with %q, want %q (%v)", op, body, want, err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	server.EnableHTTP2 = true
	server.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS13}
	server.StartTLS()
	defer server.Close()
	config := fmt.Sprintf(`apiVersion: v1
kind: Config
current-context: local
clusters:
- name: local
  cluster:
    server: %q
    certificate-authority: ca.crt
users:
- name: operator
  user:
    token: local-fixture
contexts:
- name: local
  context:
    cluster: local
    user: operator
`, server.URL)
	checkAPI(t, os.WriteFile(path, []byte(config), 0600))
	checkAPI(t, os.WriteFile(filepath.Join(dir, "ca.crt"), ca, 0600))
	valid := `{"namespace":"dev","name":"target-1","shard":1}`
	for _, bad := range []string{
		`{"namespace":"dev","name":"../wrong","shard":0}`,
		`{"namespace":"*","name":"wrong","shard":0}`,
		`{"namespace":"","name":"wrong","shard":0}`,
		`{"namespace":"dev","name":"wrong","shard":18446744073709551616}`,
		`{"namespace":"dev","name":"wrong","shard":-1}`,
		`{"namespace":"dev","name":"wrong"}`,
		strings.Repeat(valid+",", 4095) + valid,
	} {
		if out, err := streamCommand(t, path, "["+valid+","+bad+"]"); err == nil || bytes.Contains(out, []byte("local-fixture")) {
			t.Fatalf("invalid input accepted or credential leaked: %s", out)
		}
	}
	mu.Lock()
	if len(calls) != 0 {
		t.Errorf("invalid input reached the server: %v", calls)
	}
	mu.Unlock()
	want := map[string]int{"GET /api/v1": 2, "GET " + prefix + "denied": 1, "GET " + prefix + "busy": 3, "GET " + prefix + "gone": 1}
	jobs := []string{}
	for i := range 66 {
		name := fmt.Sprintf("target-%d", i)
		jobs = append(jobs, fmt.Sprintf(`{"namespace":"dev","name":%q,"shard":%d}`, name, i))
		want["GET "+prefix+name] = 1
		want["PATCH "+prefix+name] = 1
	}
	for _, name := range []string{"gone", "denied", "busy"} {
		jobs = append(jobs, fmt.Sprintf(`{"namespace":"dev","name":%q,"shard":1}`, name))
	}
	out, err := streamCommand(t, path, "["+strings.Join(jobs, ",")+"]")
	var report map[string]int
	expected := map[string]int{"attempts": 71, "successes": 67, "errors": 4, "retries": 2, "terminal": 1, "exhausted": 1}
	if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 1 || json.Unmarshal(out, &report) != nil || !maps.Equal(report, expected) {
		t.Errorf("unexpected report or exit after terminal and exhausted keys: %s (%v)", out, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !maps.Equal(calls, want) || len(sessions) != 2 {
		t.Errorf("got %d distinct operations on %d sessions; want %d on two", len(calls), len(sessions), len(want))
		for op, count := range want {
			if calls[op] != count {
				t.Errorf("%s count %d want %d", op, calls[op], count)
				break
			}
		}
	}
}
