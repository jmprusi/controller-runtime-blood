//go:build envtest

package integration

import (
	"context"
	"errors"
	"fmt"
	"testing"

	core "k8s.io/api/core/v1"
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

type onlineFeed struct {
	cache.Informer
	reject bool
	ready  chan toolscache.ResourceEventHandler
}

func (f *onlineFeed) AddEventHandlerWithOptions(h toolscache.ResourceEventHandler, _ toolscache.HandlerOptions) (toolscache.ResourceEventHandlerRegistration, error) {
	if f.reject {
		return nil, errLateRejected
	}
	f.ready <- h
	return &jobSubscription{}, nil
}

func runUpstreamLateInformer(ctx context.Context, cfg *rest.Config, ns string) error {
	mgr, err := newSourceManager(cfg, ns)
	if err != nil {
		return err
	}
	var main controller.Controller
	startup := &onlineFeed{ready: make(chan toolscache.ResourceEventHandler, 1)}
	late := &onlineFeed{ready: make(chan toolscache.ResourceEventHandler, 1)}
	feed := func(f *onlineFeed) *source.TypedInformer[*core.ConfigMap, reconcile.Request] {
		return &source.TypedInformer[*core.ConfigMap, reconcile.Request]{Informer: f,
			Handler: handler.TypedFuncs[*core.ConfigMap, reconcile.Request]{CreateFunc: func(_ context.Context, e event.TypedCreateEvent[*core.ConfigMap], q standardQueue) {
				prefix := "add-"
				if e.IsInInitialList {
					prefix = "initial-"
				}
				q.Add(reconcile.Request{NamespacedName: client.ObjectKey{Namespace: ns, Name: prefix + e.Object.ResourceVersion}})
			}},
		}
	}
	publish := func(f *onlineFeed, name string, initial bool) error {
		select {
		case h := <-f.ready:
			h.OnAdd(externalJob(name), initial)
			f.ready <- h
			return nil
		default:
			return fmt.Errorf("handler missing after watch returned")
		}
	}
	for _, name := range []string{"main", "peer"} {
		b := builder.ControllerManagedBy(mgr).Named(name).For(&core.ConfigMap{}).
			WithOptions(controller.Options{SkipNameValidation: new(true), MaxConcurrentReconciles: 1})
		if name == "main" {
			b = b.WatchesRawSource(feed(startup))
		}
		ctrl, err := b.Build(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			if name == "main" {
				var err error
				switch req.Name {
				case "boot":
					err = publish(startup, "boot", true)
				case "refuse":
					if e := main.Watch(feed(&onlineFeed{reject: true})); !errors.Is(e, errLateRejected) {
						return reconcile.Result{}, fmt.Errorf("missing synchronous attachment failure (%v)", e)
					}
					err = publish(startup, "survivor", false)
				case "attach":
					if err = main.Watch(feed(late)); err == nil {
						err = publish(late, "attached", true)
					}
				case "emit":
					if err = publish(late, "fresh", false); err == nil {
						err = publish(startup, "last", false)
					}
				}
				if err != nil {
					return reconcile.Result{}, err
				}
			}
			key := client.ObjectKey{Namespace: ns, Name: name + "-" + req.Name}
			return reconcile.Result{}, client.IgnoreNotFound(mgr.GetAPIReader().Get(ctx, key, &core.ConfigMap{}))
		}))
		if err != nil {
			return err
		}
		if name == "main" {
			main = ctrl
		}
	}
	return mgr.Start(ctx)
}

// The late feed has no initial data and never reports sync. The first
// notification is published by the same worker after Watch has returned.
func TestKubernetesLateInformer(t *testing.T) {
	exerciseLateSources(t, "late-informer", runUpstreamLateInformer, func(create func(string, ...string)) {
		create("boot", "main-initial-boot")
		create("refuse", "main-add-survivor")
		create("attach", "main-initial-attached")
		create("emit", "main-add-fresh", "main-add-last")
	})
}
