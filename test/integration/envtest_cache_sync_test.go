//go:build envtest

package integration

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// Let the root source sync against a disposable apiserver. Hold only the
// secondary's first collection request (LIST or streaming WATCH), after
// discovery. A configured source deadline must fail startup, close the
// HTTP/2 stream, and prevent reconciliation of the already queued root.
func TestKubernetesCacheSyncTimeout(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "greeting"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			const limit = 850 * time.Millisecond
			c := provisionOperator(t, cfg, "cache-sync-"+binary)
			root := upstreamGreeting()
			root.SetName("ready")
			root.SetNamespace(c.ns)
			root.Object["spec"] = map[string]any{"message": "delayed secondary"}
			_, err := c.greetings.Create(ctx, root, metav1.CreateOptions{})
			checkAPI(t, err)
			roots := "/apis/lab.example/v1/namespaces/" + c.ns + "/greetings"
			children := "/api/v1/namespaces/" + c.ns + "/configmaps"
			var stalled atomic.Bool
			disconnected := make(chan time.Duration, 1)
			trace, front := proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
				if op != "GET "+children && op != "WATCH "+children {
					return false
				}
				first := stalled.CompareAndSwap(false, true)
				start := time.Now()
				select {
				case <-r.Context().Done():
					if first {
						disconnected <- time.Since(start)
					}
				case <-ctx.Done():
				}
				return true
			})
			var upstream func(context.Context) error
			if binary == "upstream" {
				options := manager.Options{}
				options.Controller.CacheSyncTimeout = limit
				upstream = func(ctx context.Context) error { return runUpstreamGreeting(ctx, front, options, c.ns) }
			}
			start := time.Now()
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				args := []string{"kubeconfig", c.ns, "--kubeconfig-server-options", "--http2", "--watch", "--cache-sync-timeout-ms=8000",
					fmt.Sprintf("--cache-sync-timeout-ms=greetings,%d", limit.Milliseconds())}
				if binary != "greeting" {
					args = append([]string{"operator"}, args...)
				}
				return c.configured(ctx, binary, args...)
			}, upstream)
			defer run.kill()
			select {
			case <-run.done:
				if run.err == nil || (!strings.Contains(run.err.Error(), "caches to sync") && !strings.Contains(run.out.String(), "timed out waiting for cache sync")) {
					t.Fatalf("expected cache sync timeout, got %v %s", run.err, run.out.String())
				}
			case <-time.After(5 * time.Second):
				t.Fatal("configured startup budget did not stop the manager")
			}
			if elapsed := time.Since(start); elapsed < limit*9/10 {
				t.Fatalf("startup failed too early after %s", elapsed)
			}
			select {
			case elapsed := <-disconnected:
				if elapsed <= 0 || elapsed > limit+time.Second {
					t.Fatalf("blocked stream lifetime %s", elapsed)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("controller left its pending collection stream open")
			}
			trace.require(t, "ok GET "+roots)
			for _, op := range []string{"PATCH " + roots + "/ready", "PATCH " + roots + "/ready/status", "GET " + children + "/ready", "POST " + children} {
				if n := trace.count(op); n != 0 {
					t.Errorf("%s reached the apiserver %d times before sync", op, n)
				}
			}
		})
	}
}
