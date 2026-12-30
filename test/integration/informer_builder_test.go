//go:build offline

package integration

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// Keep the normal builder, queue, primary filter and late Watch path.
// Only the two notification transports are application-owned test doubles.
func TestInformerBuilder(t *testing.T) {
	type job struct{ Name string }
	external := func(f *foreignInformer, prefix string) *source.TypedInformer[job, reconcile.Request] {
		return &source.TypedInformer[job, reconcile.Request]{
			Informer: f,
			Predicates: []predicate.TypedPredicate[job]{predicate.TypedFuncs[job]{
				CreateFunc: func(e event.TypedCreateEvent[job]) bool { return e.Object.Name != "hidden" },
			}},
			Handler: handler.TypedFuncs[job, reconcile.Request]{
				CreateFunc: func(_ context.Context, e event.TypedCreateEvent[job], q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
					name := prefix + e.Object.Name
					if e.IsInInitialList {
						name = "initial-" + name
					}
					q.Add(reconcile.Request{NamespacedName: client.ObjectKey{Namespace: "dev", Name: name}})
				},
			},
		}
	}
	for _, mode := range []string{"active", "attach-failure"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				m := newBuilderManager(t)
				f := &foreignInformer{}
				refused := errors.New("informer refused attachment")
				if mode == "attach-failure" {
					f.reject = refused
				}
				var seen []string
				ctrl, err := builder.ControllerManagedBy(m).Named("jobs").
					For(&core.ConfigMap{}, builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
						return o.GetLabels()["enabled"] == "yes"
					}))).
					WatchesRawSource(external(f, "raw-")).
					Build(reconcile.Func(func(_ context.Context, r reconcile.Request) (reconcile.Result, error) {
						seen = append(seen, r.String())
						return reconcile.Result{}, nil
					}))
				if err != nil || len(m.added) != 1 || f.handler != nil {
					t.Fatalf("build %v, registrations %d, attached early %v", err, len(m.added), f.handler != nil)
				}
				done := make(chan error, 1)
				go func() { done <- m.added[0].Start(ctx) }()
				synctest.Wait()
				if mode == "attach-failure" {
					if err := <-done; !errors.Is(err, refused) || len(seen) != 0 || f.handler != nil {
						t.Fatalf("start %v, seen %v, handler %v", err, seen, f.handler)
					}
					return
				}
				if f.handler == nil || f.reg.syncChecks != 0 || len(m.cache.ready) != 1 {
					t.Fatal("expected one primary plus an independently attached raw informer")
				}
				root := <-m.cache.ready
				root.Add(&core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "dev", Name: "invisible"}})
				root.Add(&core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "dev", Name: "local", Labels: map[string]string{"enabled": "yes"}}})
				synctest.Wait()
				f.handler.OnAdd(job{"hidden"}, false)
				f.handler.OnAdd(job{"seed"}, true)
				synctest.Wait()
				late := &foreignInformer{reject: refused}
				if err := ctrl.Watch(external(late, "late-")); !errors.Is(err, refused) {
					t.Fatalf("late rejection %v", err)
				}
				late.reject = nil
				if err := ctrl.Watch(external(late, "late-")); err != nil || late.handler == nil {
					t.Fatalf("late watch %v", err)
				}
				late.handler.OnAdd(job{"next"}, false)
				synctest.Wait()
				f.handler.OnAdd(job{"still-active"}, false)
				synctest.Wait()
				want := []string{"dev/local", "dev/initial-raw-seed", "dev/late-next", "dev/raw-still-active"}
				if !slices.Equal(seen, want) {
					t.Fatalf("got %v, want %v", seen, want)
				}
				cancel()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}
