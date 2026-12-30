//go:build envtest

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Upstream may absorb watch errors inside its reflector before invoking
// an error callback. Compare the observable recovery, then separately
// check the local hooks' per-attempt decision records.
func TestKubernetesWatchErrors(t *testing.T) {
	cfg, _ := startControlPlane(t)
	const diagnostic = "private-watch-message"
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 28*time.Second)
			defer cancel()
			c := provisionOperator(t, cfg, "watch-errors-"+binary)
			path := "/apis/lab.example/v1/namespaces/" + c.ns + "/greetings"
			var attempts atomic.Int32
			trace, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
				if op == "WATCH "+path {
					r.Header.Set("Accept", "application/json")
					r.Header.Set("Accept-Encoding", "identity")
				}
				return false
			}, func(r *http.Response) {
				watch := r.Request.URL.Query().Get("watch")
				if r.Request.URL.Path != path || watch != "true" && watch != "1" || r.StatusCode != 200 {
					return
				}
				index := attempts.Add(1) - 1
				if index >= 3 {
					return
				}
				status := []struct {
					code   int
					reason string
				}{{429, "TooManyRequests"}, {503, "ServiceUnavailable"}, {410, "Expired"}}[index]
				data := fmt.Sprintf(`{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"%s","message":"%s","code":%d}`, status.reason, diagnostic, status.code)
				if status.code == 503 {
					r.Status = "503 Service Unavailable"
					r.StatusCode = status.code
				} else {
					data = `{"type":"ERROR","object":` + data + "}\n"
				}
				_ = r.Body.Close()
				r.Body = io.NopCloser(strings.NewReader(data))
				r.Header.Set("Content-Type", "application/json")
				r.Header.Del("Content-Length")
				r.ContentLength = int64(len(data))
				r.TransferEncoding = nil
			})
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return RunUpstreamGreeting(ctx, front, c.ns) }
			}
			args := []string{"kubeconfig", c.ns, "--watch", "--http2", "--kubeconfig-server-options", "--log-watch-errors"}
			if binary != "greeting" {
				args = append([]string{"operator"}, args...)
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.configured(ctx, binary, args...) }, upstream)
			defer run.stop(t)
			awaitOperator(t, run, "retry and relist", func() (bool, string) {
				return attempts.Load() >= 4, fmt.Sprintf("opened %d watches", attempts.Load())
			})
			item := upstreamGreeting()
			item.SetNamespace(c.ns)
			item.SetName("after-recovery")
			item.Object["spec"] = map[string]any{"message": "still running"}
			_, err := c.greetings.Create(ctx, item, metav1.CreateOptions{})
			checkAPI(t, err)
			awaitOperator(t, run, "reconcile on the recovered watch", func() (bool, string) {
				obj, err := c.greetings.Get(ctx, item.GetName(), metav1.GetOptions{})
				checkAPI(t, err)
				ready, _, _ := unstructured.NestedBool(obj.Object, "status", "ready")
				return ready, "no Ready update"
			})
			run.stop(t)
			if upstream != nil {
				return
			}
			if n := trace.count("GET " + path); n != 2 {
				t.Errorf("%d list requests, expected initial and relist only", n)
			}
			data := run.out.Bytes()
			if bytes.Contains(data, []byte(diagnostic)) || bytes.Contains(data, []byte(c.cfg.BearerToken)) {
				t.Fatal("watch log disclosed diagnostic or credential")
			}
			var got []map[string]any
			for line := range bytes.SplitSeq(bytes.TrimSpace(data), []byte{'\n'}) {
				var record map[string]any
				checkAPI(t, json.Unmarshal(line, &record))
				got = append(got, record)
			}
			record := func(code int, action string) map[string]any {
				return map[string]any{"event": "watch-error", "apiVersion": "lab.example/v1", "kind": "Greeting", "namespace": c.ns, "code": float64(code), "action": action}
			}
			if !reflect.DeepEqual(got, []map[string]any{record(429, "retry"), record(503, "retry"), record(410, "relist")}) {
				t.Fatalf("watch decisions %v", got)
			}
		})
	}
}
