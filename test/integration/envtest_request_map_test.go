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
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const requestTarget = "lab.example/request"

func requestTargetHandler() handler.EventHandler {
	return handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		target := obj.GetAnnotations()[requestTarget]
		if target == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: client.ObjectKey{Namespace: obj.GetNamespace(), Name: target}}}
	})
}

func requestMapOptions() controller.Options {
	return controller.Options{SkipNameValidation: new(true), MaxConcurrentReconciles: 1}
}

func upstreamRequestMap(ctx context.Context, cfg *rest.Config, ns string, filtered, concurrent bool) error {
	if !concurrent {
		return runUpstreamRequests(ctx, cfg, ns, filtered, requestTargetHandler())
	}
	return serveUpstreamRequests(ctx, cfg, ns, filtered, requestTargetHandler(), func(_ manager.Manager, b *builder.Builder) error {
		options := requestMapOptions()
		options.NewQueue = func(_ string, _ workqueue.TypedRateLimiter[reconcile.Request]) workqueue.TypedRateLimitingInterface[reconcile.Request] {
			return workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
		}
		b.WithOptions(options)
		return nil
	})
}

func runUpstreamRequests(ctx context.Context, cfg *rest.Config, ns string, filtered bool, enqueue handler.EventHandler) error {
	return serveUpstreamRequests(ctx, cfg, ns, filtered, enqueue, nil)
}

func serveUpstreamRequests(ctx context.Context, cfg *rest.Config, ns string, filtered bool, enqueue handler.EventHandler, configure func(manager.Manager, *builder.Builder) error) error {
	mgr, err := manager.New(cfg, manager.Options{
		HealthProbeBindAddress: "0", Metrics: metrics.Options{BindAddress: "0"},
		Cache: cache.Options{
			DefaultNamespaces: map[string]cache.Config{ns: {}},
			ByObject: map[client.Object]cache.ByObject{
				&core.ConfigMap{}: {Label: labels.SelectorFromSet(labels.Set{"watched": "yes"})},
			},
		},
	})
	if err != nil {
		return err
	}
	b := builder.ControllerManagedBy(mgr).Named("request-map").For(&core.ConfigMap{}).WithOptions(requestMapOptions())
	if filtered {
		b.Watches(&core.ServiceAccount{}, enqueue, builder.WithPredicates(predicate.LabelChangedPredicate{}))
	} else {
		b.Watches(&core.ServiceAccount{}, enqueue)
	}
	if configure != nil {
		if err := configure(mgr, b); err != nil {
			return err
		}
	}
	err = b.Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
		err := mgr.GetAPIReader().Get(ctx, req.NamespacedName, &core.ConfigMap{})
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}))
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

// Only the root with label watched=yes is present in the cache. A separate
// ServiceAccount handler still has to enqueue an absent key and a filtered
// one. Compare the resulting successful and not-found GETs through the same
// gateway and with identical RBAC on all four implementations.
func TestKubernetesRequestMap(t *testing.T) {
	exerciseRequestMap(t, false, false)
}

func TestKubernetesWatchFilter(t *testing.T) {
	exerciseRequestMap(t, true, false)
}

func TestKubernetesConcurrentQueue(t *testing.T) {
	exerciseRequestMap(t, false, true)
}

func exerciseRequestMap(t *testing.T, filtered, concurrent bool) {
	t.Helper()
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "requests"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "request-map-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch"}},
				{APIGroups: []string{""}, Resources: []string{"serviceaccounts"}, Verbs: []string{"list", "watch"}},
			})
			cm := c.admin.CoreV1().ConfigMaps(c.ns)
			for _, name := range []string{"selected", "excluded"} {
				obj := &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}}
				if name == "selected" {
					obj.Labels = map[string]string{"watched": "yes"}
				}
				_, err := cm.Create(ctx, obj, metav1.CreateOptions{})
				checkAPI(t, err)
			}
			accounts := c.admin.CoreV1().ServiceAccounts(c.ns)
			link, err := accounts.Create(ctx, &core.ServiceAccount{
				ObjectMeta: metav1.ObjectMeta{Name: "source", Annotations: map[string]string{requestTarget: "gone"}},
			}, metav1.CreateOptions{})
			checkAPI(t, err)
			trace, front := proxyKubeconfig(t, c)
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return upstreamRequestMap(ctx, front, c.ns, filtered, concurrent) }
			}
			args := []string{"kubeconfig", "v1", "ConfigMap", c.ns, "--watch", "--workers=1", "--kubeconfig-server-options", "--selector=watched=yes",
				`--map-request=v1,ServiceAccount,metadata.annotations["lab.example/request"]`}
			if filtered {
				args = append(args, "--watch-filter=requests,v1,ServiceAccount,labels")
			}
			if concurrent {
				args = append(args, "--concurrent-queue=requests")
			}
			if binary != "requests" {
				args = append([]string{"requests"}, args...)
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.configured(ctx, binary, args...) }, upstream)
			defer run.stop(t)
			path := "/api/v1/namespaces/" + c.ns + "/"
			roots, secondary := path+"configmaps", path+"serviceaccounts"
			missing := "missing GET " + roots + "/gone"
			excluded := "ok GET " + roots + "/excluded"
			selected := "ok GET " + roots + "/selected"
			expect := func(stage string, gone, other int) {
				t.Helper()
				awaitOperator(t, run, stage, func() (bool, string) {
					nowGone, nowOther, nowSelected := trace.count(missing), trace.count(excluded), trace.count(selected)
					return nowGone == gone && nowOther == other && nowSelected == 1,
						fmt.Sprintf("missing=%d excluded=%d selected=%d", nowGone, nowOther, nowSelected)
				})
			}
			expect("initial missing key", 1, 0)
			link.Annotations[requestTarget] = "excluded"
			link, err = accounts.Update(ctx, link, metav1.UpdateOptions{})
			checkAPI(t, err)
			if filtered {
				// A later ServiceAccount ADD on the same watch proves the
				// annotation-only update passed through the informer. It
				// must update the store without enqueueing either target.
				_, err = accounts.Create(ctx, &core.ServiceAccount{
					ObjectMeta: metav1.ObjectMeta{Name: "checkpoint", Annotations: map[string]string{requestTarget: "checkpoint"}},
				}, metav1.CreateOptions{})
				checkAPI(t, err)
				awaitOperator(t, run, "checkpoint create", func() (bool, string) {
					return trace.count("missing GET "+roots+"/checkpoint") == 1, "missing checkpoint"
				})
				expect("annotation-only update suppressed", 1, 0)
				// A label change must see the suppressed value as the old
				// target and enqueue it alongside the newest target.
				link.Labels = map[string]string{"revision": "two"}
				link.Annotations[requestTarget] = "gone"
				link, err = accounts.Update(ctx, link, metav1.UpdateOptions{})
				checkAPI(t, err)
				expect("labels changed, old and new targets", 2, 1)
				link.Annotations[requestTarget] = "excluded"
				link, err = accounts.Update(ctx, link, metav1.UpdateOptions{})
				checkAPI(t, err)
				checkAPI(t, accounts.Delete(ctx, link.Name, metav1.DeleteOptions{}))
				expect("delete uses latest suppressed state", 2, 2)
				checkAPI(t, accounts.Delete(ctx, "checkpoint", metav1.DeleteOptions{}))
				awaitOperator(t, run, "checkpoint delete", func() (bool, string) {
					return trace.count("missing GET "+roots+"/checkpoint") == 2, "delete not drained"
				})
				run.stop(t)
				trace.require(t, "WATCH "+roots, "WATCH "+secondary)
				for op, want := range map[string]int{
					"GET " + secondary + "/source": 0, "GET " + roots + "/excluded": 2,
					"GET " + roots + "/selected": 1, "GET " + roots + "/gone": 2, "GET " + roots + "/checkpoint": 2,
				} {
					if n := trace.count(op); n != want {
						t.Errorf("%s count %d want %d", op, n, want)
					}
				}
				return
			}
			expect("retarget old and new names", 2, 1)
			link.Annotations["extra"] = "same-key"
			link, err = accounts.Update(ctx, link, metav1.UpdateOptions{})
			checkAPI(t, err)
			expect("deduplicate the same target", 2, 2)
			checkAPI(t, accounts.Delete(ctx, link.Name, metav1.DeleteOptions{}))
			expect("delete wakes the last name", 2, 3)
			run.stop(t)
			trace.require(t, "WATCH "+roots, "WATCH "+secondary)
			if trace.count("GET "+secondary+"/source") != 0 || trace.count("GET "+roots+"/excluded") != 3 || trace.count("GET "+roots+"/gone") != 2 {
				t.Fatal("unexpected direct mapping requests")
			}
		})
	}
}
