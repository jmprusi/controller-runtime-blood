//go:build envtest

package integration

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const queueRank = "ops.example/priority"

func upstreamConcurrentPriority(ctx context.Context, cfg *rest.Config, ns string) error {
	mgr, err := manager.New(cfg, manager.Options{
		HealthProbeBindAddress: "0", Metrics: metrics.Options{BindAddress: "0"},
		Cache: cache.Options{NewInformer: listFirstInformer, DefaultNamespaces: map[string]cache.Config{ns: {}},
			ByObject: map[client.Object]cache.ByObject{&core.ConfigMap{}: {Label: labels.SelectorFromSet(labels.Set{"watched": "yes"})}}},
	})
	if err != nil {
		return err
	}
	type queue = workqueue.TypedRateLimitingInterface[reconcile.Request]
	opts := controller.Options{SkipNameValidation: new(true), MaxConcurrentReconciles: 2,
		NewQueue: func(_ string, _ workqueue.TypedRateLimiter[reconcile.Request]) queue {
			return priorityqueue.New[reconcile.Request]("")
		},
	}
	offer := func(q queue, obj client.Object) {
		rank, err := strconv.Atoi(obj.GetAnnotations()[queueRank])
		if err != nil {
			rank = 0
		}
		q.(priorityqueue.PriorityQueue[reconcile.Request]).AddWithOpts(priorityqueue.AddOpts{Priority: &rank}, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(obj)})
	}
	events := handler.Funcs{
		CreateFunc: func(_ context.Context, e event.CreateEvent, q queue) { offer(q, e.Object) },
		UpdateFunc: func(_ context.Context, e event.UpdateEvent, q queue) { offer(q, e.ObjectNew) },
		DeleteFunc: func(_ context.Context, e event.DeleteEvent, q queue) { offer(q, e.Object) },
	}
	err = builder.ControllerManagedBy(mgr).Named("requests").Watches(&core.ConfigMap{}, events).WithOptions(opts).
		Complete(reconcile.Func(func(ctx context.Context, key reconcile.Request) (reconcile.Result, error) {
			return reconcile.Result{}, client.IgnoreNotFound(mgr.GetAPIReader().Get(ctx, key.NamespacedName, &core.ConfigMap{}))
		}))
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

// A lower-ranked peer on the same watch fences several higher-priority
// updates while the first GET is still blocked. One worker must stay free
// for the peer. The busy key must run exactly once more after release.
func TestKubernetesConcurrentPriority(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "requests"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "priority-"+binary, []rbac.PolicyRule{{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch"}}})
			maps := c.admin.CoreV1().ConfigMaps(c.ns)
			create := func(name, watched, rank string) *core.ConfigMap {
				t.Helper()
				item, err := maps.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"watched": watched}, Annotations: map[string]string{queueRank: rank}}}, metav1.CreateOptions{})
				checkAPI(t, err)
				return item
			}
			current := create("busy", "yes", "0")
			create("outside", "no", "100")
			path := "/api/v1/namespaces/" + c.ns + "/configmaps"
			busy, peer := "GET "+path+"/busy", "GET "+path+"/peer"
			var held atomic.Bool
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			trace, front := proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
				if op == busy && held.CompareAndSwap(false, true) {
					select {
					case <-release:
					case <-r.Context().Done():
					case <-ctx.Done():
					}
				}
				return false
			})
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return upstreamConcurrentPriority(ctx, front, c.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				args := []string{"kubeconfig", "v1", "ConfigMap", c.ns, "--kubeconfig-server-options", "--http2", "--watch", "--workers=2", "--selector=watched=yes", "--concurrent-priority-queue=requests", "--priority-annotation=" + queueRank}
				if binary != "requests" {
					args = append([]string{"requests"}, args...)
				}
				return c.configured(ctx, binary, args...)
			}, upstream)
			defer run.stop(t)
			defer unblock()
			awaitOperator(t, run, "busy worker and watch startup", func() (bool, string) {
				return held.Load() && trace.count("WATCH "+path) == 1, "initial GET or watch missing"
			})
			for _, rank := range []string{"5", "20", "-1"} {
				current.Annotations[queueRank] = rank
				var err error
				current, err = maps.Update(ctx, current, metav1.UpdateOptions{})
				checkAPI(t, err)
			}
			create("peer", "yes", "-10")
			wait := func(op string, want int) {
				t.Helper()
				awaitOperator(t, run, op, func() (bool, string) {
					n := trace.count(op)
					return n >= want, fmt.Sprintf("count %d want %d", n, want)
				})
			}
			wait("ok "+peer, 1)
			if n := trace.count(busy); n != 1 {
				t.Fatalf("locked key received %d concurrent requests", n)
			}
			unblock()
			wait("ok "+busy, 2)
			checkAPI(t, maps.Delete(ctx, "busy", metav1.DeleteOptions{}))
			wait("missing "+busy, 1)
			run.stop(t)
			for op, want := range map[string]int{"GET " + path: 1, "WATCH " + path: 1, busy: 3, peer: 1, "GET " + path + "/outside": 0} {
				if got := trace.count(op); got != want {
					t.Errorf("%s count %d want %d", op, got, want)
				}
			}
		})
	}
}
