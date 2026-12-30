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
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// Attach after the ServiceAccount cache has synced, while the normal
// annotation mapper is still watching the same objects. Translate only
// notices carrying a stage label to a root key, via the controller's queue.
func runUpstreamCacheListener(ctx context.Context, cfg *rest.Config, ns string) error {
	return serveUpstreamRequests(ctx, cfg, ns, false, requestTargetHandler(), func(mgr manager.Manager, b *builder.Builder) error {
		keys := make(chan event.GenericEvent, 16)
		b.WatchesRawSource(source.Channel(keys, &handler.EnqueueRequestForObject{}))
		return mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
			inf, err := mgr.GetCache().GetInformer(ctx, &core.ServiceAccount{})
			if err != nil {
				return err
			}
			if !toolscache.WaitForCacheSync(ctx.Done(), inf.HasSynced) {
				return ctx.Err()
			}
			emit := func(key string) {
				select {
				case keys <- event.GenericEvent{Object: &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: key, Namespace: ns}}}:
				case <-ctx.Done():
				}
			}
			finish := make(chan struct{}, 1)
			handle, err := inf.AddEventHandler(accountListener(func(key string) {
				emit(key)
				if key == "add-after" {
					select {
					case finish <- struct{}{}:
					default:
					}
				}
			}))
			if err != nil {
				return err
			}
			if !toolscache.WaitForCacheSync(ctx.Done(), handle.HasSynced) {
				return ctx.Err()
			}
			emit("ready")
			select {
			case <-ctx.Done():
				return nil
			case <-finish:
				if err := inf.RemoveEventHandler(handle); err != nil {
					return err
				}
				emit("stopped")
			}
			return nil
		}))
	})
}

func TestKubernetesCacheListener(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "listener-"+binary, []rbac.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch"}},
				{APIGroups: []string{""}, Resources: []string{"serviceaccounts"}, Verbs: []string{"list", "watch"}},
			})
			accounts := c.admin.CoreV1().ServiceAccounts(c.ns)
			create := func(name, stage, proof string) *core.ServiceAccount {
				t.Helper()
				obj := &core.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"stage": stage}}}
				if proof != "" {
					obj.Annotations = map[string]string{requestTarget: proof}
				}
				created, err := accounts.Create(ctx, obj, metav1.CreateOptions{})
				checkAPI(t, err)
				return created
			}
			first := create("seed", "alpha", "")
			base := "/api/v1/namespaces/" + c.ns + "/"
			roots, secondary := base+"configmaps", base+"serviceaccounts"
			var expired atomic.Bool
			trace, front := expiringDeleteProxy(t, c, secondary, &expired)
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return runUpstreamCacheListener(ctx, front, c.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := c.configured(ctx, binary, "--listener")
				cmd.Stdin = strings.NewReader(c.ns)
				return cmd
			}, upstream)
			defer run.stop(t)
			expect, seen, want := requestChecks(t, run, trace, roots)
			expect("initial-alpha", "ready")
			first.Labels["stage"] = "beta"
			_, err := accounts.Update(ctx, first, metav1.UpdateOptions{})
			checkAPI(t, err)
			expect("update-alpha-beta")
			checkAPI(t, accounts.Delete(ctx, "seed", metav1.DeleteOptions{}))
			expect("delete-beta")
			create("gap", "gap", "")
			expect("add-gap")
			if n := trace.count("WATCH " + secondary); n != 1 {
				t.Fatalf("got %d watches before expiry, want one shared informer", n)
			}
			checkAPI(t, accounts.Delete(ctx, "gap", metav1.DeleteOptions{}))
			expect("lost-gap")
			create("after", "after", "")
			expect("add-after", "stopped")
			// The original mapper still observes this event. A listener that
			// was not removed would also request add-ignored.
			create("ignore", "ignored", "proof")
			expect("proof")
			awaitMissingMarkerReplies(t, run, trace, roots, want)
			run.stop(t)
			if !expired.Load() || trace.count("WATCH "+secondary) < 2 || !maps.Equal(seen(), want) {
				t.Fatalf("listener recovery or removal failed: %v", seen())
			}
		})
	}
}

func accountListener(emit func(string)) toolscache.ResourceEventHandlerDetailedFuncs {
	stage := func(obj any) string { return obj.(*core.ServiceAccount).Labels["stage"] }
	return toolscache.ResourceEventHandlerDetailedFuncs{
		AddFunc: func(obj any, initial bool) {
			s := stage(obj)
			if s == "" {
				return
			}
			if initial {
				emit("initial-" + s)
				return
			}
			emit("add-" + s)
		},
		UpdateFunc: func(old, cur any) {
			if s := stage(cur); s != "" {
				emit("update-" + stage(old) + "-" + s)
			}
		},
		DeleteFunc: func(obj any) {
			prefix := "delete-"
			if tomb, ok := obj.(toolscache.DeletedFinalStateUnknown); ok {
				obj = tomb.Obj
				prefix = "lost-"
			}
			if s := stage(obj); s != "" {
				emit(prefix + s)
			}
		},
	}
}
