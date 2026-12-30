//go:build envtest

package integration

import (
	"context"
	"maps"
	"os/exec"
	"strings"
	"sync/atomic"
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

func runUpstreamDynamicListener(ctx context.Context, cfg *rest.Config, ns string) error {
	mgr, err := newSourceManager(cfg, ns)
	if err != nil {
		return err
	}
	keys := make(chan event.GenericEvent, 16)
	emit := func(key string) {
		select {
		case keys <- event.GenericEvent{Object: &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: key, Namespace: ns}}}:
		case <-ctx.Done():
		}
	}
	emit("started")
	// The single worker serializes subscription changes. Informer events
	// only enqueue requests and never mutate the registration from a callback.
	var active cache.Informer
	var handle toolscache.ResourceEventHandlerRegistration
	err = builder.ControllerManagedBy(mgr).Named("dynamic-listener").For(&core.ConfigMap{}).
		WatchesRawSource(source.Channel(keys, &handler.EnqueueRequestForObject{})).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1, SkipNameValidation: new(true)}).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			var obj core.ConfigMap
			var done reconcile.Result
			if req.Name != "subscription" {
				return done, client.IgnoreNotFound(mgr.GetAPIReader().Get(ctx, req.NamespacedName, &obj))
			}
			if err := mgr.GetClient().Get(ctx, req.NamespacedName, &obj); err != nil {
				return done, client.IgnoreNotFound(err)
			}
			if obj.Data["state"] == "off" {
				if active == nil {
					return done, nil
				}
				if err := active.RemoveEventHandler(handle); err != nil {
					return done, err
				}
				if err := mgr.GetCache().RemoveInformer(ctx, &core.ServiceAccount{}); err != nil {
					return done, err
				}
				active = nil
				emit("stopped")
				return done, nil
			}
			if active != nil {
				return done, nil
			}
			inf, err := mgr.GetCache().GetInformer(ctx, &core.ServiceAccount{})
			if err != nil {
				return done, err
			}
			reg, err := inf.AddEventHandler(accountListener(emit))
			if err != nil {
				return done, err
			}
			if !toolscache.WaitForCacheSync(ctx.Done(), reg.HasSynced) {
				return done, ctx.Err()
			}
			active, handle = inf, reg
			emit("ready")
			return done, nil
		}))
	if err != nil {
		return err
	}
	return mgr.Start(ctx)
}

// Deactivate the final subscription, change the collection while detached,
// then reattach. A leaked listener would publish "add-away" or duplicate
// updates. A stale snapshot would miss the replacement or publish the old row.
func TestKubernetesDynamicListener(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "lazy-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch"}},
				{APIGroups: []string{""}, Resources: []string{"serviceaccounts"}, Verbs: []string{"list", "watch"}},
			})
			accounts := c.admin.CoreV1().ServiceAccounts(c.ns)
			create := func(name, stage string) *core.ServiceAccount {
				t.Helper()
				obj, err := accounts.Create(ctx, &core.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"stage": stage}}}, metav1.CreateOptions{})
				checkAPI(t, err)
				return obj
			}
			first := create("seed", "alpha")
			path := "/api/v1/namespaces/" + c.ns + "/"
			root, secondary := path+"configmaps", path+"serviceaccounts"
			var expired atomic.Bool
			trace, front := expiringDeleteProxy(t, c, secondary, &expired)
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return runUpstreamDynamicListener(ctx, front, c.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := c.configured(ctx, binary, "--dynamic-listener")
				cmd.Stdin = strings.NewReader(c.ns)
				return cmd
			}, upstream)
			defer run.stop(t)
			expect, seen, want := requestChecks(t, run, trace, root)
			expect("started")
			if trace.count("WATCH "+secondary) != 0 || trace.count("GET "+secondary) != 0 {
				t.Fatal("subscription started before the first request")
			}
			mapsAPI := c.admin.CoreV1().ConfigMaps(c.ns)
			sub, err := mapsAPI.Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "subscription", Labels: map[string]string{"watched": "yes"}}, Data: map[string]string{"state": "on"}}, metav1.CreateOptions{})
			checkAPI(t, err)
			expect("initial-alpha", "ready")
			first.Labels["stage"] = "beta"
			_, err = accounts.Update(ctx, first, metav1.UpdateOptions{})
			checkAPI(t, err)
			expect("update-alpha-beta")
			checkAPI(t, accounts.Delete(ctx, "seed", metav1.DeleteOptions{}))
			expect("delete-beta")
			create("gap", "gap")
			expect("add-gap")
			if trace.count("WATCH "+secondary) != 1 {
				t.Fatal("listener opened a second physical watch")
			}
			checkAPI(t, accounts.Delete(ctx, "gap", metav1.DeleteOptions{}))
			expect("lost-gap")
			// A barrier on the resumed stream rules out stopping between
			// the replacement list and establishment of its next watch.
			create("resume", "resumed")
			expect("add-resumed")
			checkAPI(t, accounts.Delete(ctx, "resume", metav1.DeleteOptions{}))
			expect("delete-resumed")
			set := func(value string) {
				t.Helper()
				sub.Data["state"] = value
				sub, err = mapsAPI.Update(ctx, sub, metav1.UpdateOptions{})
				checkAPI(t, err)
			}
			set("off")
			expect("stopped")
			before := trace.count("WATCH " + secondary)
			away := create("seed", "away")
			set("on")
			expect("initial-away", "ready")
			away.Labels["stage"] = "new"
			_, err = accounts.Update(ctx, away, metav1.UpdateOptions{})
			checkAPI(t, err)
			expect("update-away-new")
			set("off")
			expect("stopped")
			run.stop(t)
			if !expired.Load() || before < 2 || trace.count("WATCH "+secondary) != before+1 || trace.count("WATCH "+root) != 1 || !maps.Equal(seen(), want) {
				t.Fatalf("unexpected generation or routing: old watches %d, total %d, markers %v", before, trace.count("WATCH "+secondary), seen())
			}
		})
	}
}
