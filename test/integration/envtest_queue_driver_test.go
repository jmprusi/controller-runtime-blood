//go:build envtest

package integration

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os/exec"
	"slices"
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
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// client-go serializes the storage hooks under its own queue lock. Signal
// the worker only once the entire burst can compete for the next turn.
type newestDelivery struct {
	items []liveDelivery
	full  chan struct{}
}

func (s *newestDelivery) Len() int           { return len(s.items) }
func (s *newestDelivery) Touch(liveDelivery) {}
func (s *newestDelivery) Push(key liveDelivery) {
	s.items = append(s.items, key)
	if key.shard == 3 {
		select {
		case s.full <- struct{}{}:
		default:
		}
	}
}
func (s *newestDelivery) Pop() liveDelivery {
	index := len(s.items) - 1
	key := s.items[index]
	s.items = s.items[:index]
	return key
}

func upstreamQueueDriver(ctx context.Context, cfg *rest.Config, ns string) error {
	mgr, err := newSourceManager(cfg, ns)
	if err != nil {
		return err
	}
	full := make(chan struct{}, 1)
	var built atomic.Int32
	opts := controller.TypedOptions[liveDelivery]{MaxConcurrentReconciles: 1, SkipNameValidation: new(true),
		NewQueue: func(name string, limiter workqueue.TypedRateLimiter[liveDelivery]) liveDeliveryQueue {
			if name == "delivery" && limiter != nil {
				built.Add(1)
			}
			ordered := workqueue.NewTypedWithConfig(workqueue.TypedQueueConfig[liveDelivery]{Queue: &newestDelivery{full: full}})
			delays := workqueue.NewTypedDelayingQueueWithConfig(workqueue.TypedDelayingQueueConfig[liveDelivery]{Queue: ordered})
			return workqueue.NewTypedRateLimitingQueueWithConfig(limiter, workqueue.TypedRateLimitingQueueConfig[liveDelivery]{DelayingQueue: delays})
		},
	}
	events := handler.TypedFuncs[client.Object, liveDelivery]{CreateFunc: func(_ context.Context, e event.CreateEvent, q liveDeliveryQueue) {
		switch e.Object.GetName() {
		case "hold":
			q.Add(liveDelivery{"hold", 0})
		case "batch":
			for _, i := range []int{1, 2, 2, 3} {
				q.Add(liveDelivery{"batch", i})
			}
		}
	}}
	err = builder.TypedControllerManagedBy[liveDelivery](mgr).Named("delivery").WithOptions(opts).
		Watches(&core.ConfigMap{}, events).
		Complete(reconcile.TypedFunc[liveDelivery](func(ctx context.Context, k liveDelivery) (reconcile.Result, error) {
			if built.Load() != 1 {
				return reconcile.Result{}, fmt.Errorf("unexpected queue construction count %d", built.Load())
			}
			key := client.ObjectKey{Namespace: ns, Name: fmt.Sprintf("gated-%s-%d", k.name, k.shard)}
			if err := client.IgnoreNotFound(mgr.GetAPIReader().Get(ctx, key, &core.ConfigMap{})); err != nil {
				return reconcile.Result{}, err
			}
			if k.name == "hold" {
				select {
				case <-ctx.Done():
				case <-full:
				}
			}
			return reconcile.Result{}, nil
		}))
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

// The first key occupies the sole worker while a real watch event enqueues
// 1, 2, 2, 3. Check actual order, coalescing, a failed request and cancellation
// without timing assumptions or relying on the application's own counters.
func TestKubernetesTypedQueueDriver(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		for _, mode := range []string{"dispatch", "cancel"} {
			t.Run(binary+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 28*time.Second)
				defer cancel()
				c := provisionScopedOperator(t, cfg, "driver-"+binary+"-"+mode, []rbac.PolicyRule{
					{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch"}},
				})
				roots := "/api/v1/namespaces/" + c.ns + "/configmaps"
				prefix := "GET " + roots + "/"
				var mu sync.Mutex
				var observed []string
				var injected atomic.Bool
				trace, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
					if key, ok := strings.CutPrefix(op, prefix); ok {
						mu.Lock()
						observed = append(observed, key)
						mu.Unlock()
						r.Header.Set("Accept-Encoding", "identity")
					}
					return false
				}, func(r *http.Response) {
					if r.Request.URL.Path != roots+"/gated-batch-1" || !injected.CompareAndSwap(false, true) {
						return
					}
					failQueuedRead(r)
				})
				var upstream func(context.Context) error
				if binary == "upstream" {
					upstream = func(ctx context.Context) error { return upstreamQueueDriver(ctx, front, c.ns) }
				}
				run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
					cmd := c.configured(ctx, binary, "--typed-driver")
					cmd.Stdin = strings.NewReader(c.ns)
					return cmd
				}, upstream)
				defer run.stop(t)
				expect, seen, counts := requestChecks(t, run, trace, roots)
				create := func(name string) {
					t.Helper()
					_, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{
						ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"watched": "yes"}},
					}, metav1.CreateOptions{})
					checkAPI(t, err)
				}
				want := []string{"gated-hold-0"}
				create("hold")
				expect(want...)
				if mode == "dispatch" {
					create("batch")
					want = append(want, "gated-batch-3", "gated-batch-2", "gated-batch-1", "gated-batch-1")
					expect(want[1:]...)
				}
				run.stop(t)
				mu.Lock()
				got := slices.Clone(observed)
				mu.Unlock()
				if !slices.Equal(got, want) || !maps.Equal(seen(), counts) || injected.Load() != (mode == "dispatch") || trace.count("WATCH "+roots) != 1 {
					t.Fatalf("dispatch order %v, want %v, injected error=%v, watches=%d", got, want, injected.Load(), trace.count("WATCH "+roots))
				}
			})
		}
	}
}

func failQueuedRead(r *http.Response) {
	data := `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"InternalError","message":"try again","code":500}`
	_ = r.Body.Close()
	r.Status = "500 Internal Server Error"
	r.StatusCode = 500
	r.Body = io.NopCloser(strings.NewReader(data))
	r.ContentLength = int64(len(data))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Del("Content-Length")
	r.Header.Del("Content-Encoding")
	r.TransferEncoding = nil
}
