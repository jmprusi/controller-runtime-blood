//go:build envtest

package integration

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	clientfeatures "k8s.io/client-go/features"
	clientfeaturestesting "k8s.io/client-go/features/testing"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func upstreamConcurrentResync(ctx context.Context, cfg *rest.Config, ns string) error {
	period := time.Second
	mgr, err := manager.New(cfg, manager.Options{
		HealthProbeBindAddress: "0", Metrics: metrics.Options{BindAddress: "0"},
		Cache: cache.Options{
			SyncPeriod: &period, DefaultNamespaces: map[string]cache.Config{ns: {}},
			ByObject: map[client.Object]cache.ByObject{
				&core.ConfigMap{}: {Label: labels.SelectorFromSet(labels.Set{"watched": "yes"})},
			}},
	})
	if err != nil {
		return err
	}
	options := controller.Options{SkipNameValidation: new(true), MaxConcurrentReconciles: 2,
		NewQueue: func(_ string, _ workqueue.TypedRateLimiter[reconcile.Request]) workqueue.TypedRateLimitingInterface[reconcile.Request] {
			return workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		},
	}
	err = builder.ControllerManagedBy(mgr).Named("requests").For(&core.ConfigMap{}).WithOptions(options).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			return reconcile.Result{}, mgr.GetAPIReader().Get(ctx, req.NamespacedName, &core.ConfigMap{})
		}))
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

// No writes occur after startup. Repeated successful GETs of the peer
// prove at least two local resyncs without relying on controller-specific
// jitter or an assumed wall-clock offset for the first tick.
func TestKubernetesConcurrentResync(t *testing.T) {
	clientfeaturestesting.SetFeatureDuringTest(t, clientfeatures.WatchListClient, false)
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "requests"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "resync-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch"}},
			})
			maps := c.admin.CoreV1().ConfigMaps(c.ns)
			for name, enabled := range map[string]string{"busy": "yes", "peer": "yes", "outside": "no"} {
				_, err := maps.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"watched": enabled}}}, metav1.CreateOptions{})
				checkAPI(t, err)
			}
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
				upstream = func(ctx context.Context) error { return upstreamConcurrentResync(ctx, front, c.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				args := []string{"kubeconfig", "v1", "ConfigMap", c.ns, "--kubeconfig-server-options", "--http2", "--watch", "--workers=2", "--selector=watched=yes", "--concurrent-queue=requests", "--sync-period-ms=1000"}
				if binary != "requests" {
					args = append([]string{"requests"}, args...)
				}
				return c.configured(ctx, binary, args...)
			}, upstream)
			defer run.stop(t)
			defer unblock()
			awaitOperator(t, run, "peer processed twice after initial dispatch", func() (bool, string) {
				n := trace.count("ok " + peer)
				return held.Load() && n >= 3, fmt.Sprintf("peer completed %d reads", n)
			})
			if n := trace.count(busy); n != 1 {
				t.Fatalf("concurrent delivery of busy key: %d reads", n)
			}
			unblock()
			awaitOperator(t, run, "busy work and coalesced follow-up", func() (bool, string) {
				n := trace.count("ok " + busy)
				return n >= 2, fmt.Sprintf("busy completed %d reads", n)
			})
			run.stop(t)
			for op, want := range map[string]int{"GET " + path: 1, "WATCH " + path: 1, "GET " + path + "/outside": 0} {
				if got := trace.count(op); got != want {
					t.Fatalf("%s: got %d calls, want %d", op, got, want)
				}
			}
		})
	}
}
