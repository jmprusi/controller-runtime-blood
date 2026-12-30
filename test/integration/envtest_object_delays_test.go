//go:build envtest

package integration

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

func runUpstreamObjectDelays(ctx context.Context, cfg *rest.Config, ns string) error {
	mgr, err := newSourceManager(cfg, ns)
	if err != nil {
		return err
	}
	opts := controller.Options{
		SkipNameValidation: new(true), MaxConcurrentReconciles: 1,
		RateLimiter: workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](40*time.Millisecond, time.Second),
		NewQueue: func(_ string, limiter workqueue.TypedRateLimiter[reconcile.Request]) standardQueue {
			delays := &objectDelays{
				TypedInterface: workqueue.NewTyped[reconcile.Request](),
				limiter:        limiter, waiting: make(map[reconcile.Request]*time.Timer),
				hold: 250 * time.Millisecond,
			}
			return workqueue.NewTypedRateLimitingQueueWithConfig(limiter, workqueue.TypedRateLimitingQueueConfig[reconcile.Request]{DelayingQueue: delays})
		},
	}
	events := source.Func(func(_ context.Context, q standardQueue) error {
		for _, name := range []string{"early", "retry"} {
			q.Add(reconcile.Request{NamespacedName: client.ObjectKey{Namespace: ns, Name: name}})
		}
		return nil
	})
	var requeued bool
	err = builder.ControllerManagedBy(mgr).Named("object-delays").WithOptions(opts).For(&core.ConfigMap{}).WatchesRawSource(events).
		Complete(reconcile.Func(func(ctx context.Context, k reconcile.Request) (reconcile.Result, error) {
			if k.Namespace != ns {
				return reconcile.Result{}, fmt.Errorf("wrong delay queue namespace %s", k)
			}
			mark := client.ObjectKey{Namespace: ns, Name: "seen-" + k.Name}
			if err := client.IgnoreNotFound(mgr.GetAPIReader().Get(ctx, mark, &core.ConfigMap{})); err != nil {
				return reconcile.Result{}, err
			}
			if k.Name == "retry" && !requeued {
				requeued = true
				return reconcile.Result{RequeueAfter: 70 * time.Millisecond}, nil
			}
			return reconcile.Result{RequeueAfter: time.Hour}, nil
		}))
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

// Real errors and explicit requeues both go through the policy. A watch
// event interrupts one fixed hour-long timer. All remaining timers must
// be discarded on shutdown. The elapsed lower bounds are independent of
// the precise rounding of wall time (Go) or monotonic time (Blood).
func TestKubernetesObjectDelays(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "delays-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"watch", "get", "list"}},
			})
			roots := "/api/v1/namespaces/" + c.ns + "/configmaps"
			var mu sync.Mutex
			var times []time.Time
			var failed atomic.Bool
			trace, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
				if op == "GET "+roots+"/seen-retry" {
					mu.Lock()
					times = append(times, time.Now())
					mu.Unlock()
					r.Header.Set("Accept-Encoding", "identity")
				}
				return false
			}, func(r *http.Response) {
				if r.Request.URL.Path == roots+"/seen-retry" && failed.CompareAndSwap(false, true) {
					failQueuedRead(r)
				}
			})
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return runUpstreamObjectDelays(ctx, front, c.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := c.configured(ctx, binary, "--object-delays")
				cmd.Stdin = strings.NewReader(c.ns)
				return cmd
			}, upstream)
			defer run.stop(t)
			expect, seen, counts := requestChecks(t, run, trace, roots)
			expect("seen-early", "seen-retry", "seen-retry", "seen-retry")
			awaitMissingMarkerReplies(t, run, trace, roots, counts)
			_, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "early", Labels: map[string]string{"watched": "yes"}},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			expect("seen-early")
			awaitMissingMarkerReplies(t, run, trace, roots, counts)
			run.stop(t)
			mu.Lock()
			defer mu.Unlock()
			if !failed.Load() || len(times) != 3 || !maps.Equal(seen(), counts) || trace.count("WATCH "+roots) != 1 {
				t.Fatalf("expected one 500, three retry reads, two early reads and one watch, got %v, failures=%v", seen(), failed.Load())
			}
			for i, floor := range []time.Duration{290 * time.Millisecond, 320 * time.Millisecond} {
				elapsed := times[i+1].Sub(times[i])
				if elapsed < floor-3*time.Millisecond {
					t.Fatalf("retry gap %d was %v, expected at least %v", i, elapsed, floor)
				}
				t.Logf("delay %d took %v (floor %v)", i, elapsed, floor)
			}
		})
	}
}
