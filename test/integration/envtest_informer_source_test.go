//go:build envtest

package integration

import (
	"context"
	"fmt"
	"maps"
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
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// An application can deliver events independently of the manager's shared
// watches. Publish the initial image while attaching, then drive changes
// from real reconciliation. The subscription itself never reports sync.
type externalJobs struct {
	cache.Informer
	ready chan toolscache.ResourceEventHandler
}

type jobSubscription struct {
	toolscache.ResourceEventHandlerRegistration
}

func (s *jobSubscription) HasSynced() bool { return false }
func externalJob(key string) *core.ConfigMap {
	return &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "job", ResourceVersion: key}}
}
func (s *externalJobs) AddEventHandlerWithOptions(h toolscache.ResourceEventHandler, _ toolscache.HandlerOptions) (toolscache.ResourceEventHandlerRegistration, error) {
	s.ready <- h
	h.OnAdd(externalJob("hidden"), true)
	h.OnAdd(externalJob("seed"), true)
	return &jobSubscription{}, nil
}

func upstreamExternalJobs(ctx context.Context, cfg *rest.Config, ns string) error {
	mgr, err := newSourceManager(cfg, ns)
	if err != nil {
		return err
	}
	jobs := &externalJobs{ready: make(chan toolscache.ResourceEventHandler, 1)}
	send := func(q standardQueue, key string) {
		q.Add(reconcile.Request{NamespacedName: client.ObjectKey{Namespace: ns, Name: key}})
	}
	feed := &source.TypedInformer[*core.ConfigMap, reconcile.Request]{
		Informer: jobs,
		Predicates: []predicate.TypedPredicate[*core.ConfigMap]{
			predicate.TypedFuncs[*core.ConfigMap]{
				CreateFunc: func(e event.TypedCreateEvent[*core.ConfigMap]) bool { return e.Object.ResourceVersion != "hidden" },
				UpdateFunc: func(e event.TypedUpdateEvent[*core.ConfigMap]) bool {
					return e.ObjectOld.ResourceVersion != e.ObjectNew.ResourceVersion
				},
				DeleteFunc: func(e event.TypedDeleteEvent[*core.ConfigMap]) bool { return e.Object.ResourceVersion != "protected" },
			},
		},
		Handler: handler.TypedFuncs[*core.ConfigMap, reconcile.Request]{
			CreateFunc: func(_ context.Context, e event.TypedCreateEvent[*core.ConfigMap], q standardQueue) {
				if e.IsInInitialList {
					send(q, "initial-"+e.Object.ResourceVersion)
				} else {
					send(q, "add-"+e.Object.ResourceVersion)
				}
			},
			UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[*core.ConfigMap], q standardQueue) {
				send(q, "old-"+e.ObjectOld.ResourceVersion)
				send(q, "new-"+e.ObjectNew.ResourceVersion)
			},
			DeleteFunc: func(_ context.Context, e event.TypedDeleteEvent[*core.ConfigMap], q standardQueue) {
				if e.DeleteStateUnknown {
					send(q, "lost-"+e.Object.ResourceVersion)
				} else {
					send(q, "delete-"+e.Object.ResourceVersion)
				}
			},
		},
	}
	for _, name := range []string{"main", "peer"} {
		build := builder.ControllerManagedBy(mgr).Named(name).For(&core.ConfigMap{}).WithOptions(controller.Options{SkipNameValidation: new(true), MaxConcurrentReconciles: 1})
		if name == "main" {
			build = build.WatchesRawSource(feed)
		}
		err = build.Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			if req.Namespace != ns {
				return reconcile.Result{}, fmt.Errorf("wrong informer scope %s", req)
			}
			if name == "main" && req.Name == "activate" {
				select {
				case h := <-jobs.ready:
					h.OnAdd(externalJob("visible"), false)
					h.OnUpdate(externalJob("same"), externalJob("same"))
					h.OnUpdate(externalJob("before"), externalJob("after"))
					h.OnDelete(externalJob("present"))
					h.OnDelete(toolscache.DeletedFinalStateUnknown{Key: "job", Obj: externalJob("missing")})
					h.OnDelete(toolscache.DeletedFinalStateUnknown{Key: "job", Obj: externalJob("protected")})
				case <-ctx.Done():
					return reconcile.Result{}, ctx.Err()
				}
			}
			marker := client.ObjectKey{Namespace: ns, Name: name + "-" + req.Name}
			return reconcile.Result{}, client.IgnoreNotFound(mgr.GetAPIReader().Get(ctx, marker, &core.ConfigMap{}))
		}))
		if err != nil {
			return err
		}
	}
	return mgr.Start(ctx)
}

func TestKubernetesInformerSource(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			c := provisionScopedOperator(t, cfg, "external-"+binary, []rbac.PolicyRule{{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "watch", "list"}}})
			trace, front := proxyKubeconfigIntercept(t, c, true, nil)
			var upstream func(context.Context) error
			if binary == "upstream" {
				upstream = func(ctx context.Context) error { return upstreamExternalJobs(ctx, front, c.ns) }
			}
			run := startOperator(t, ctx, func(ctx context.Context) *exec.Cmd {
				cmd := c.configured(ctx, binary, "--external-jobs")
				cmd.Stdin = strings.NewReader(c.ns)
				return cmd
			}, upstream)
			defer run.stop(t)
			roots := "/api/v1/namespaces/" + c.ns + "/configmaps"
			expect, seen, counts := requestChecks(t, run, trace, roots)
			expect("main-initial-seed")
			for _, name := range []string{"activate", "finish"} {
				_, err := c.admin.CoreV1().ConfigMaps(c.ns).Create(ctx, &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"watched": "yes"}}}, metav1.CreateOptions{})
				checkAPI(t, err)
				if name == "activate" {
					expect("main-activate", "peer-activate", "main-add-visible", "main-old-before", "main-new-after", "main-delete-present", "main-lost-missing")
				} else {
					expect("main-finish", "peer-finish")
				}
			}
			awaitMissingMarkerReplies(t, run, trace, roots, counts)
			run.stop(t)
			if !maps.Equal(seen(), counts) || trace.count("WATCH "+roots) != 1 {
				t.Fatalf("external jobs %v, want %v on one shared watch", seen(), counts)
			}
		})
	}
}
