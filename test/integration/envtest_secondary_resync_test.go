//go:build envtest

package integration

import (
	"context"
	"fmt"
	"os/exec"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	clientfeatures "k8s.io/client-go/features"
	clientfeaturestesting "k8s.io/client-go/features/testing"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func upstreamSecondaryResync(ctx context.Context, cfg *rest.Config, ns string) error {
	off, period := time.Duration(0), 1500*time.Millisecond
	mgr, err := manager.New(cfg, manager.Options{
		HealthProbeBindAddress: "0", Metrics: metrics.Options{BindAddress: "0"},
		Cache: cache.Options{
			SyncPeriod: &off, DefaultNamespaces: map[string]cache.Config{ns: {}},
			ByObject: map[client.Object]cache.ByObject{
				&core.ConfigMap{}:      {Label: labels.SelectorFromSet(labels.Set{"watched": "yes"})},
				&core.ServiceAccount{}: {SyncPeriod: &period},
			},
		},
	})
	if err != nil {
		return err
	}
	updates := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return true },
	}
	err = builder.ControllerManagedBy(mgr).Named("secondary-resync").
		For(&core.ConfigMap{}).WithOptions(requestMapOptions()).
		Watches(&core.ServiceAccount{}, requestTargetHandler(), builder.WithPredicates(updates)).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			err := mgr.GetAPIReader().Get(ctx, req.NamespacedName, &core.ConfigMap{})
			return reconcile.Result{}, client.IgnoreNotFound(err)
		}))
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

// No writes or reconnects after startup. Repeated GETs for the absent target
// require synthetic updates on the secondary, while the root is read once.
// Upstream applies jitter, so compare effects instead of exact tick times.
func TestKubernetesSecondaryResync(t *testing.T) {
	clientfeaturestesting.SetFeatureDuringTest(t, clientfeatures.WatchListClient, false)
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "requests"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "secondary-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch"}},
				{APIGroups: []string{""}, Resources: []string{"serviceaccounts"}, Verbs: []string{"list", "watch"}},
			})
			_, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: "initial", Labels: map[string]string{"watched": "yes"}},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			_, err = c.admin.CoreV1().ServiceAccounts(c.ns).Create(ctx, &core.ServiceAccount{
				ObjectMeta: metav1.ObjectMeta{Name: "source", Annotations: map[string]string{requestTarget: "absent"}},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			trace, front := proxyKubeconfig(t, c)
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return upstreamSecondaryResync(ctx, front, c.ns) }
			}
			args := []string{"kubeconfig", "v1", "ConfigMap", c.ns, "--watch", "--workers=1", "--kubeconfig-server-options", "--selector=watched=yes",
				`--map-request=v1,ServiceAccount,metadata.annotations["lab.example/request"]`,
				"--watch-filter=requests,v1,ServiceAccount,update",
				"--watch-sync-period-ms=requests,v1,ServiceAccount,1500",
			}
			if binary != "requests" {
				args = append([]string{"requests"}, args...)
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.configured(ctx, binary, args...) }, upstream)
			defer run.stop(t)
			path := "/api/v1/namespaces/" + c.ns + "/"
			roots, secondary := path+"configmaps", path+"serviceaccounts"
			awaitOperator(t, run, "two local secondary updates", func() (bool, string) {
				n := trace.count("missing GET " + roots + "/absent")
				return n >= 2, fmt.Sprintf("target returned 404 %d times", n)
			})
			run.stop(t)
			for op, want := range map[string]int{
				"GET " + roots: 1, "WATCH " + roots: 1, "GET " + roots + "/initial": 1,
				"GET " + secondary: 1, "WATCH " + secondary: 1, "GET " + secondary + "/source": 0,
			} {
				if got := trace.count(op); got != want {
					t.Fatalf("%s: got %d calls, want %d", op, got, want)
				}
			}
		})
	}
}
