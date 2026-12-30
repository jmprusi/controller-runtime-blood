//go:build envtest

package integration

import (
	"context"
	"maps"
	"net/http"
	"os/exec"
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
	"sigs.k8s.io/controller-runtime/pkg/source"
)

type liveSyncSource struct {
	ns     string
	queued chan event.GenericEvent
	open   chan struct{}
}

var _ source.SyncingSource = (*liveSyncSource)(nil)

func (s *liveSyncSource) Start(_ context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	for range 1024 {
		q.Add(reconcile.Request{NamespacedName: client.ObjectKey{Namespace: s.ns, Name: "pending"}})
	}
	s.queued <- event.GenericEvent{Object: &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: "waiting"}}}
	return nil
}

func (s *liveSyncSource) WaitForSync(ctx context.Context) error {
	select {
	case <-s.open:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func runUpstreamSyncSource(ctx context.Context, cfg *rest.Config, ns string, typed bool) error {
	mgr, err := newSourceManager(cfg, ns)
	if err != nil {
		return err
	}
	gate := &liveSyncSource{ns, make(chan event.GenericEvent, 1), make(chan struct{})}
	open := sync.OnceFunc(func() { close(gate.open) })
	for _, name := range []string{"free", "gated"} {
		if name == "gated" && typed {
			if err := installTypedSource(mgr, gate); err != nil {
				return err
			}
			continue
		}
		b := builder.ControllerManagedBy(mgr).Named(name).For(&core.ConfigMap{})
		if name == "free" {
			b.WatchesRawSource(source.Channel(gate.queued, &handler.EnqueueRequestForObject{}))
		} else {
			b.WatchesRawSource(gate)
		}
		err := b.WithOptions(controller.Options{SkipNameValidation: new(true), MaxConcurrentReconciles: 1}).
			Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
				key := client.ObjectKey{Namespace: req.Namespace, Name: name + "-" + req.Name}
				if err := mgr.GetAPIReader().Get(ctx, key, &core.ConfigMap{}); client.IgnoreNotFound(err) != nil {
					return reconcile.Result{}, err
				}
				if key.Name == "free-release" {
					open()
				}
				return reconcile.Result{}, nil
			}))
		if err != nil {
			return err
		}
	}
	return mgr.Start(ctx)
}

// Both controllers share one watch. One of them cannot dispatch its initial
// prefix or watch events until the other sees a dedicated release object.
// The proxy checks ordering at the API boundary, without sleeps.
func TestKubernetesSyncingSource(t *testing.T) {
	exerciseKubernetesSyncingSource(t, false)
}

func TestKubernetesTypedBuilder(t *testing.T) {
	exerciseKubernetesSyncingSource(t, true)
}

func exerciseKubernetesSyncingSource(t *testing.T, typed bool) {
	t.Helper()
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		for _, mode := range []string{"release", "cancel"} {
			t.Run(binary+"/"+mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				c := provisionScopedOperator(t, cfg, "sync-"+binary+"-"+mode, []rbac.PolicyRule{
					{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list", "watch"}},
				})
				roots := "/api/v1/namespaces/" + c.ns + "/configmaps"
				var released, premature atomic.Bool
				trace, front := proxyKubeconfigHooks(t, c, true, func(_ *http.Request, op string) bool {
					if op == "GET "+roots+"/free-release" {
						released.Store(true)
					}
					if strings.HasPrefix(op, "GET "+roots+"/gated-") && !released.Load() {
						premature.Store(true)
					}
					return false
				}, nil)
				var upstream func(context.Context) error
				if binary == "upstream" {
					upstream = func(ctx context.Context) error { return runUpstreamSyncSource(ctx, front, c.ns, typed) }
				}
				run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
					option := "--sync-source"
					if typed {
						option = "--typed-builder"
					}
					cmd := c.configured(ctx, binary, option)
					cmd.Stdin = strings.NewReader(c.ns)
					return cmd
				}, upstream)
				defer run.stop(t)
				expect, seen, want := requestChecks(t, run, trace, roots)
				create := func(name string) {
					t.Helper()
					_, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{
						ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"watched": "yes"}},
					}, metav1.CreateOptions{})
					checkAPI(t, err)
				}
				expect("free-waiting")
				create("held")
				expect("free-held")
				if typed {
					create("filtered")
					expect("free-filtered")
				}
				if mode == "release" {
					create("release")
					if typed {
						expect("free-release", "gated-pending-gone", "gated-external-0", "gated-external-1",
							"gated-held-0", "gated-held-1", "gated-release-0", "gated-release-1")
						create("after")
						expect("free-after", "gated-after-0", "gated-after-1")
						checkAPI(t, c.admin.CoreV1().ConfigMaps(c.ns).Delete(ctx, "after", metav1.DeleteOptions{}))
						expect("free-after", "gated-after-gone")
					} else {
						expect("free-release", "gated-pending", "gated-held", "gated-release")
						create("after")
						expect("free-after", "gated-after")
					}
				}
				awaitMissingMarkerReplies(t, run, trace, roots, want)
				run.stop(t)
				if n := trace.count("WATCH " + roots); n != 1 || premature.Load() || !maps.Equal(seen(), want) {
					t.Fatalf("watches=%d premature=%t, requests %v, want %v", n, premature.Load(), seen(), want)
				}
			})
		}
	}
}
