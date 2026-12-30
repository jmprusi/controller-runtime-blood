//go:build envtest

package integration

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func upstreamReadThrough(ctx context.Context, cfg *rest.Config, ns, kind string, bypass, collection bool) error {
	instance := func() client.Object {
		if kind == "ConfigMap" {
			return &core.ConfigMap{}
		}
		return &core.ServiceAccount{}
	}
	cacheClient := &client.CacheOptions{}
	if bypass {
		cacheClient.DisableFor = []client.Object{instance()}
	}
	mgr, err := manager.New(cfg, manager.Options{
		Cache:   cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
		Client:  client.Options{Cache: cacheClient},
		Metrics: metrics.Options{BindAddress: "0"}, HealthProbeBindAddress: "0",
	})
	if err != nil {
		return err
	}
	repeated := true
	err = builder.ControllerManagedBy(mgr).Named("read-through").For(&core.ConfigMap{}).
		WithOptions(controller.Options{SkipNameValidation: &repeated}).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			if err := mgr.GetAPIReader().Get(ctx, req.NamespacedName, &core.ConfigMap{}); err != nil {
				return reconcile.Result{}, client.IgnoreNotFound(err)
			}
			if collection {
				var list client.ObjectList = &core.ServiceAccountList{}
				if kind == "ConfigMap" {
					list = &core.ConfigMapList{}
				}
				return reconcile.Result{}, mgr.GetClient().List(ctx, list, client.InNamespace(req.Namespace))
			}
			target := client.ObjectKey{Namespace: req.Namespace, Name: "greeting-worker"}
			return reconcile.Result{}, mgr.GetClient().Get(ctx, target, instance())
		}))
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

// For an unwatched kind, a cached read requires a LIST/WATCH and a bypass
// requires only a GET or LIST. Grant exactly one of these sets of permissions
// and inspect the real traffic. No application-level watches on the
// dependency are registered before the first root is seen.
func TestKubernetesReadThrough(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "requests"} {
		for _, mode := range []string{"cached", "live", "list-cached", "list-live"} {
			t.Run(binary+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
				defer cancel()
				bypass := strings.HasSuffix(mode, "live")
				collection := strings.HasPrefix(mode, "list-")
				rule := rbac.PolicyRule{APIGroups: []string{""}, Resources: []string{"serviceaccounts"}, Verbs: []string{"list", "watch"}}
				if bypass && collection {
					rule.Verbs = []string{"list"}
				} else if bypass {
					rule.Verbs = []string{"get"}
					rule.ResourceNames = []string{"greeting-worker"}
				}
				c := provisionOperator(t, cfg, "read-"+binary+"-"+mode, rule)
				trace, front := proxyKubeconfig(t, c)
				var upstream func(context.Context) error
				if binary == "upstream" {
					upstream = func(ctx context.Context) error {
						return upstreamReadThrough(ctx, front, c.ns, "ServiceAccount", bypass, collection)
					}
				}
				dependency := "--read-dependency=v1,ServiceAccount,greeting-worker"
				if collection {
					dependency = "--list-dependency=v1,ServiceAccount"
				}
				args := []string{"kubeconfig", "v1", "ConfigMap", c.ns, "--watch", "--workers=1", "--kubeconfig-server-options", dependency}
				if bypass {
					args = append(args, "--bypass-cache=v1,ServiceAccount")
				}
				if binary != "requests" {
					args = append([]string{"requests"}, args...)
				}
				run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.configured(ctx, binary, args...) }, upstream)
				defer run.stop(t)
				base := "/api/v1/namespaces/" + c.ns + "/"
				roots, deps := base+"configmaps", base+"serviceaccounts"
				key := "GET " + deps + "/greeting-worker"
				direct, forbidden := key, "GET "+deps
				if collection {
					direct, forbidden = forbidden, direct
				}
				awaitOperator(t, run, "root watch", func() (bool, string) {
					return trace.count("WATCH "+roots) > 0, "no ConfigMap watch"
				})
				if trace.count(key)+trace.count("GET "+deps)+trace.count("WATCH "+deps) != 0 {
					t.Fatal("read an unwatched kind before the first root existed")
				}
				// Seeing the last root handled by the single worker guarantees
				// it finished registering both earlier subscriptions.
				for i, name := range []string{"first", "second", "barrier"} {
					_, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{
						ObjectMeta: metav1.ObjectMeta{Name: name},
					}, metav1.CreateOptions{})
					checkAPI(t, err)
					awaitOperator(t, run, "reconcile "+name, func() (bool, string) {
						rootReads := trace.count("ok GET " + roots + "/" + name)
						if bypass {
							return rootReads > 0 && trace.count("ok "+direct) >= i+1, fmt.Sprintf("root reads=%d live reads=%d", rootReads, trace.count("ok "+direct))
						}
						return rootReads > 0 && trace.count("WATCH "+deps) > 0 && trace.count("ok GET "+deps) > 0,
							fmt.Sprintf("root reads=%d dependency watches=%d", rootReads, trace.count("WATCH "+deps))
					})
				}
				// Automatic subscriptions in this runtime also arrange a root
				// wake-up. A bare controller-runtime cached Get has no handler.
				if !bypass && binary != "upstream" {
					first := "ok GET " + roots + "/first"
					second := "ok GET " + roots + "/second"
					awaitOperator(t, run, "first subscriber resumed after sync", func() (bool, string) {
						return trace.count(first) >= 2, fmt.Sprintf("first reads=%d", trace.count(first))
					})
					beforeFirst, beforeSecond := trace.count(first), trace.count(second)
					sa := c.admin.CoreV1().ServiceAccounts(c.ns)
					if collection {
						_, err := sa.Create(ctx, &core.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "other-worker"}}, metav1.CreateOptions{})
						checkAPI(t, err)
					} else {
						account, err := sa.Get(ctx, "greeting-worker", metav1.GetOptions{})
						checkAPI(t, err)
						account.Labels = map[string]string{"rotated": "yes"}
						_, err = sa.Update(ctx, account, metav1.UpdateOptions{})
						checkAPI(t, err)
					}
					awaitOperator(t, run, "both subscribers after update", func() (bool, string) {
						return trace.count(first) > beforeFirst && trace.count(second) > beforeSecond, fmt.Sprintf("first=%d second=%d", trace.count(first), trace.count(second))
					})
				}
				run.stop(t)
				if bypass {
					if trace.count(forbidden)+trace.count("WATCH "+deps) != 0 {
						t.Fatal("live bypass used an extra verb or created an informer")
					}
				} else if trace.count(key) != 0 || trace.count("WATCH "+deps) != 1 {
					t.Fatalf("cached access: named GETs=%d watches=%d", trace.count(key), trace.count("WATCH "+deps))
				}
			})
		}
	}
}

// The root informer keeps observing changes even when the same kind is
// explicitly excluded from the worker's cached reads. Every root callback
// performs an additional live read and no second watch.
func TestKubernetesStaticBypass(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "reference", controllerLab, "requests"} {
		for _, mode := range []string{"get", "list"} {
			t.Run(binary+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				c := provisionOperator(t, cfg, "bypass-"+binary+"-"+mode)
				trace, front := proxyKubeconfig(t, c)
				var upstream func(context.Context) error
				if binary == "upstream" {
					upstream = func(ctx context.Context) error {
						return upstreamReadThrough(ctx, front, c.ns, "ConfigMap", true, mode == "list")
					}
				}
				dependency := "--read-dependency=v1,ConfigMap,greeting-worker"
				if mode == "list" {
					dependency = "--list-dependency=v1,ConfigMap"
				}
				args := []string{"kubeconfig", "v1", "ConfigMap", c.ns, "--watch", "--workers=1", "--kubeconfig-server-options",
					dependency, "--bypass-static-cache=v1,ConfigMap"}
				if binary != "requests" {
					args = append([]string{"requests"}, args...)
				}
				run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd { return c.configured(ctx, binary, args...) }, upstream)
				defer run.stop(t)
				path := "/api/v1/namespaces/" + c.ns + "/configmaps"
				awaitOperator(t, run, "initial watch", func() (bool, string) {
					return trace.count("WATCH "+path) == 1 && trace.count("ok GET "+path) > 0, "watch not active"
				})
				reads := "ok GET " + path
				if mode == "get" {
					reads += "/greeting-worker"
				}
				for _, name := range []string{"greeting-worker", "other", "last"} {
					target := trace.count(reads) + 1
					if mode == "get" && name == "greeting-worker" {
						target++
					}
					_, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{})
					checkAPI(t, err)
					awaitOperator(t, run, "live "+mode+" for "+name, func() (bool, string) {
						return trace.count("ok GET "+path+"/"+name) > 0 && trace.count(reads) >= target, fmt.Sprintf("got %d %s, want %d", trace.count(reads), reads, target)
					})
				}
				run.stop(t)
				if trace.count("WATCH "+path) != 1 {
					t.Fatal("bypassing the read cache changed the root watch")
				}
			})
		}
	}
}
