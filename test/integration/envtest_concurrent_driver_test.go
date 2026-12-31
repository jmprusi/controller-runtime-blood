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

// Delegate FIFO storage and dirty-key tracking to client-go. Check that the
// controller gives up each borrowed key before the next worker receives it.
// Never hold the probe lock across a blocking Get.
type liveDriverQueue struct {
	workqueue.TypedRateLimitingInterface[string]
	mu       sync.Mutex
	borrowed map[string]bool
	invalid  bool
	stops    int
}

func (q *liveDriverQueue) Get() (string, bool) {
	key, closed := q.TypedRateLimitingInterface.Get()
	if !closed {
		q.mu.Lock()
		if q.borrowed[key] {
			q.invalid = true
		}
		q.borrowed[key] = true
		q.mu.Unlock()
	}
	return key, closed
}

func (q *liveDriverQueue) Done(key string) {
	q.mu.Lock()
	if !q.borrowed[key] {
		q.invalid = true
	}
	delete(q.borrowed, key)
	q.mu.Unlock()
	q.TypedRateLimitingInterface.Done(key)
}

func (q *liveDriverQueue) ShutDown() {
	q.mu.Lock()
	q.stops++
	q.mu.Unlock()
	q.TypedRateLimitingInterface.ShutDown()
}

func upstreamLiveDriver(ctx context.Context, cfg *rest.Config, ns string) error {
	mgr, err := newSourceManager(cfg, ns)
	if err != nil {
		return err
	}
	q := &liveDriverQueue{borrowed: make(map[string]bool)}
	type queue = workqueue.TypedRateLimitingInterface[string]
	opts := controller.TypedOptions[string]{
		MaxConcurrentReconciles: 2, SkipNameValidation: new(true),
		NewQueue: func(_ string, limiter workqueue.TypedRateLimiter[string]) queue {
			q.TypedRateLimitingInterface = workqueue.NewTypedRateLimitingQueue(limiter)
			return q
		},
	}
	h := handler.TypedFuncs[client.Object, string]{CreateFunc: func(_ context.Context, e event.CreateEvent, q queue) {
		switch e.Object.GetName() {
		case "hold":
			q.Add("hold")
		case "batch":
			for _, key := range []string{"hold", "hold", "hold", "peer"} {
				q.Add(key)
			}
		case "stop":
			for _, key := range []string{"left", "right", "pending"} {
				q.Add(key)
			}
		}
	}}
	err = builder.TypedControllerManagedBy[string](mgr).Named("concurrent").WithOptions(opts).
		Watches(&core.ConfigMap{}, h).
		Complete(reconcile.TypedFunc[string](func(ctx context.Context, key string) (reconcile.Result, error) {
			target := client.ObjectKey{Namespace: ns, Name: "gated-" + key}
			return reconcile.Result{}, client.IgnoreNotFound(mgr.GetAPIReader().Get(ctx, target, &core.ConfigMap{}))
		}))
	if err != nil {
		return err
	}
	if err := mgr.Start(ctx); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.invalid || len(q.borrowed) != 0 || q.stops != 1 {
		return fmt.Errorf("queue ownership error: invalid=%t, outstanding=%v, shutdowns=%d", q.invalid, q.borrowed, q.stops)
	}
	return nil
}

// Keep one worker in a real API read while a watch batch dirties its key.
// A read by the second worker proves progress, and also fences delivery of
// the duplicate offers. Stop with both workers held and one more key queued.
func TestKubernetesConcurrentDriver(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "concurrent-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch"}},
			})
			create := func(name, label string) {
				t.Helper()
				_, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"watched": label}},
				}, metav1.CreateOptions{})
				checkAPI(t, err)
			}
			create("ignored", "no")
			create("hold", "yes")
			roots := "/api/v1/namespaces/" + c.ns + "/configmaps"
			arrived := make(chan string, 8)
			disconnected := make(chan string, 2)
			release := make(chan struct{})
			stopping := make(chan struct{})
			var first sync.Once
			trace, front := proxyKubeconfigHooks(t, c, true, func(r *http.Request, op string) bool {
				if op == "GET "+roots || op == "WATCH "+roots {
					if r.URL.Query().Get("labelSelector") != "watched=yes" {
						t.Errorf("wrong source selector on %s", op)
					}
				}
				key, ok := strings.CutPrefix(op, "GET "+roots+"/")
				if !ok {
					return false
				}
				select {
				case arrived <- key:
				case <-ctx.Done():
					return true
				}
				switch key {
				case "gated-hold":
					first.Do(func() {
						select {
						case <-release:
						case <-r.Context().Done():
							t.Error("initial read canceled before peer progress")
						case <-ctx.Done():
						}
					})
				case "gated-left", "gated-right":
					select {
					case <-r.Context().Done():
						select {
						case <-stopping:
						default:
							t.Errorf("%s disconnected before manager stop", key)
						}
						select {
						case disconnected <- key:
						case <-ctx.Done():
						}
					case <-ctx.Done():
					}
					return true
				}
				return false
			}, nil)
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return upstreamLiveDriver(ctx, front, c.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := c.configured(ctx, binary, "--live-concurrent-driver")
				cmd.Stdin = strings.NewReader(c.ns)
				return cmd
			}, upstream)
			defer run.stop(t)
			next := func() string {
				t.Helper()
				select {
				case key := <-arrived:
					return key
				case <-run.done:
					t.Fatalf("manager stopped early: %v", run.err)
				case <-ctx.Done():
					t.Fatal("timed out waiting for worker progress")
				}
				return ""
			}
			if key := next(); key != "gated-hold" {
				t.Fatalf("first worker got %q", key)
			}
			// A conventional LIST and a streaming initial WATCH both use
			// GET on the collection at the gateway's response hook.
			trace.require(t, "ok GET "+roots)
			create("batch", "yes")
			if key := next(); key != "gated-peer" {
				t.Fatalf("second worker got %q while first key was active", key)
			}
			close(release)
			if key := next(); key != "gated-hold" {
				t.Fatalf("dirty follow-up got %q", key)
			}
			want := map[string]int{"gated-hold": 2, "gated-peer": 1}
			awaitMissingMarkerReplies(t, run, trace, roots, want)
			create("stop", "yes")
			blocked := map[string]bool{next(): true, next(): true}
			if !blocked["gated-left"] || !blocked["gated-right"] {
				t.Fatalf("unexpected active requests %v", blocked)
			}
			close(stopping)
			run.stop(t)
			for len(blocked) > 0 {
				select {
				case key := <-disconnected:
					if !blocked[key] {
						t.Fatalf("unexpected disconnect %s", key)
					}
					delete(blocked, key)
				case <-ctx.Done():
					t.Fatalf("active HTTP requests survived cancellation: %v", blocked)
				}
			}
			want["gated-left"], want["gated-right"] = 1, 1
			_, seen, _ := requestChecks(t, run, trace, roots)
			if got := seen(); !maps.Equal(got, want) || trace.count("WATCH "+roots) != 1 {
				t.Fatalf("GETs %v, want %v, watches=%d", got, want, trace.count("WATCH "+roots))
			}
		})
	}
}
