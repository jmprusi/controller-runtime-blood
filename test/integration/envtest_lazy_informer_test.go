//go:build envtest

package integration

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	rbac "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// No ConfigMap ever exists. An external event requests a resource informer,
// and the last deletion removes it. Reacquire only after the test has held
// the controller between generations and created a new UID under the old key.
func runUpstreamLazyInformer(ctx context.Context, cfg *rest.Config, ns string) error {
	mgr, err := newSourceManager(cfg, ns)
	if err != nil {
		return err
	}
	keys := make(chan event.GenericEvent, 16)
	emit := func(name string) {
		select {
		case keys <- event.GenericEvent{Object: &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}}:
		case <-ctx.Done():
		}
	}
	emit("begin")
	var live cache.Informer
	var registration toolscache.ResourceEventHandlerRegistration
	reconcileKey := func(ctx context.Context, req reconcile.Request) error {
		if err := client.IgnoreNotFound(mgr.GetAPIReader().Get(ctx, req.NamespacedName, &core.ConfigMap{})); err != nil {
			return err
		}
		if strings.HasPrefix(req.Name, "delete-") {
			if err := live.RemoveEventHandler(registration); err != nil {
				return err
			}
			if err := mgr.GetCache().RemoveInformer(ctx, &core.ServiceAccount{}); err != nil {
				return err
			}
			live = nil
			emit("parked")
			return nil
		}
		if req.Name != "begin" && req.Name != "parked" {
			return nil
		}
		first, err := mgr.GetCache().GetInformer(ctx, &core.ServiceAccount{}, cache.BlockUntilSynced(false))
		if err != nil {
			return err
		}
		second, err := mgr.GetCache().GetInformer(ctx, &core.ServiceAccount{})
		if err != nil {
			return err
		}
		if !first.HasSynced() || !second.HasSynced() {
			return fmt.Errorf("informer has not synced")
		}
		if err := mgr.GetFieldIndexer().IndexField(ctx, &core.ServiceAccount{}, "metadata.name", func(obj client.Object) []string { return []string{obj.GetName()} }); err != nil {
			return err
		}
		var seed core.ServiceAccount
		if err := mgr.GetCache().Get(ctx, client.ObjectKey{Namespace: ns, Name: "seed"}, &seed); err != nil {
			return err
		}
		var same core.ServiceAccountList
		if err := mgr.GetCache().List(ctx, &same, client.InNamespace(ns), client.MatchingFields{"metadata.name": "seed"}); err != nil {
			return err
		}
		if len(same.Items) != 1 || same.Items[0].UID != seed.UID || seed.UID == "" {
			return fmt.Errorf("inconsistent indexed result")
		}
		reg, err := second.AddEventHandler(accountListener(emit))
		if err != nil {
			return err
		}
		if !toolscache.WaitForCacheSync(ctx.Done(), reg.HasSynced) {
			return ctx.Err()
		}
		live, registration = second, reg
		emit("ready-" + seed.Labels["stage"])
		return nil
	}
	err = builder.ControllerManagedBy(mgr).Named("lazy-informer").For(&core.ConfigMap{}).
		WatchesRawSource(source.Channel(keys, &handler.EnqueueRequestForObject{})).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1, SkipNameValidation: new(true)}).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			return reconcile.Result{}, reconcileKey(ctx, req)
		}))
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

func TestKubernetesLazyInformer(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "unbound-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch"}},
				{APIGroups: []string{""}, Resources: []string{"serviceaccounts"}, Verbs: []string{"list", "watch"}},
			})
			accounts := c.admin.CoreV1().ServiceAccounts(c.ns)
			create := func(stage string) *core.ServiceAccount {
				t.Helper()
				item, err := accounts.Create(ctx, &core.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "seed", Labels: map[string]string{"stage": stage}}}, metav1.CreateOptions{})
				checkAPI(t, err)
				return item
			}
			first := create("alpha")
			path := "/api/v1/namespaces/" + c.ns + "/"
			primary, secondary := path+"configmaps", path+"serviceaccounts"
			begin, parked, ended := make(chan struct{}), make(chan struct{}), make(chan struct{}, 8)
			trace, front := proxyKubeconfigIntercept(t, c, true, func(r *http.Request, op string) bool {
				switch op {
				case "GET " + primary + "/begin":
					select {
					case <-begin:
					case <-r.Context().Done():
					}
				case "GET " + primary + "/parked":
					select {
					case <-parked:
					case <-r.Context().Done():
					}
				case "WATCH " + secondary:
					context.AfterFunc(r.Context(), func() {
						select {
						case ended <- struct{}{}:
						default:
						}
					})
				}
				return false
			})
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return runUpstreamLazyInformer(ctx, front, c.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := c.configured(ctx, binary, "--lazy-informer")
				cmd.Stdin = strings.NewReader(c.ns)
				return cmd
			}, upstream)
			defer run.stop(t)
			expect, seen, want := requestChecks(t, run, trace, primary)
			expect("begin")
			if trace.count("WATCH "+secondary) != 0 || trace.count("GET "+secondary) != 0 {
				t.Fatal("started an eager informer")
			}
			close(begin)
			expect("initial-alpha", "ready-alpha")
			first.Labels["stage"] = "beta"
			_, err := accounts.Update(ctx, first, metav1.UpdateOptions{})
			checkAPI(t, err)
			expect("update-alpha-beta")
			checkAPI(t, accounts.Delete(ctx, "seed", metav1.DeleteOptions{}))
			expect("delete-beta", "parked")
			select {
			case <-ended:
			case <-time.After(4 * time.Second):
				t.Fatal("removed informer left a live watch")
			}
			if trace.count("WATCH "+secondary) != 1 {
				t.Fatal("repeated acquisition created duplicate watches")
			}
			next := create("away")
			if next.UID == first.UID {
				t.Fatal("expected replacement UID")
			}
			close(parked)
			expect("initial-away", "ready-away")
			next.Labels["stage"] = "fresh"
			_, err = accounts.Update(ctx, next, metav1.UpdateOptions{})
			checkAPI(t, err)
			expect("update-away-fresh")
			run.stop(t)
			if trace.count("WATCH "+primary) != 1 || trace.count("WATCH "+secondary) != 2 || trace.count("GET "+secondary) > 2 || trace.count("GET "+secondary+"/seed") != 0 || !maps.Equal(seen(), want) {
				t.Fatalf("unexpected API traffic or stale events: markers=%v, watches=%d, lists=%d", seen(), trace.count("WATCH "+secondary), trace.count("GET "+secondary))
			}
		})
	}
}
