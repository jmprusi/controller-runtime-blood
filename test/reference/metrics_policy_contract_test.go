//go:build metricspolicy

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"
)

// Use the same manager adapter as the live delegated-review test. A local
// filter must not forward any scrape credentials or issue any API reviews.
func TestMetricsPolicyBlood(t *testing.T) {
	binary := os.Getenv("METRICS_POLICY_CLIENT")
	if binary == "" {
		binary = "../../.build/bloodclient"
	}
	watching := make(chan struct{})
	checkMetricsPolicy(t, watching, func(ctx context.Context, address, dir string) func() error {
		var ready sync.Once
		api := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.ProtoMajor != 2 || r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer policy-worker" {
				t.Error("unexpected API transport, credential or review request")
				w.WriteHeader(http.StatusForbidden)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/api/v1":
				_, _ = io.WriteString(w, `{"apiVersion":"v1","kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"configmaps","singularName":"configmap","namespaced":true,"kind":"ConfigMap","verbs":["list","watch"]}]}`)
			case "/api/v1/namespaces/dev/configmaps":
				if r.URL.Query().Get("watch") != "true" {
					_, _ = io.WriteString(w, `{"apiVersion":"v1","kind":"ConfigMapList","metadata":{"resourceVersion":"1"},"items":[]}`)
					return
				}
				ready.Do(func() { close(watching) })
				w.(http.Flusher).Flush()
				select {
				case <-r.Context().Done():
				case <-ctx.Done():
				}
			default:
				t.Error("unexpected request outside ConfigMap discovery and watch")
				w.WriteHeader(http.StatusForbidden)
			}
		}))
		api.EnableHTTP2 = true
		ca := warningTLS(t, api)
		t.Cleanup(api.Close)
		conf := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: local
  cluster: {server: %q, certificate-authority-data: %s}
contexts:
- name: local
  context: {cluster: local, user: worker}
current-context: local
users:
- name: worker
  user: {token: policy-worker}
`, api.URL, base64.StdEncoding.EncodeToString(ca))
		file := filepath.Join(t.TempDir(), "fixture.yaml")
		if err := os.WriteFile(file, []byte(conf), 0600); err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(map[string]any{"namespace": "dev", "address": address, "directory": dir, "delegate": false})
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(binary, "--metrics-policy-run", "--kubeconfig="+file)
		cmd.Env = []string{"PATH="}
		cmd.Stdin = bytes.NewReader(data)
		var output bytes.Buffer
		cmd.Stdout, cmd.Stderr = &output, &output
		return func() error {
			// Cancellation requests a graceful shutdown. Signal explicitly
			// so Wait reports the real exit status, even on a clean exit.
			if err := cmd.Start(); err != nil {
				return err
			}
			exited := make(chan error, 1)
			go func() { exited <- cmd.Wait() }()
			select {
			case <-exited:
				return fmt.Errorf("policy worker stopped early (diagnostic bytes %d)", output.Len())
			case <-ctx.Done():
			}
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				_ = cmd.Process.Kill()
				<-exited
				return err
			}
			select {
			case err := <-exited:
				if err != nil {
					return fmt.Errorf("policy worker: %w (diagnostic bytes %d)", err, output.Len())
				}
			case <-time.After(3 * time.Second):
				_ = cmd.Process.Kill()
				<-exited
				return fmt.Errorf("policy worker did not join after SIGTERM")
			}
			if output.Len() != 0 {
				return fmt.Errorf("unexpected diagnostics (%d bytes)", output.Len())
			}
			return nil
		}
	})
}
