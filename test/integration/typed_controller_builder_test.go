//go:build offline

package integration

import (
	"context"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

type deliveryKey struct {
	Name  string
	Shard int
}
type deliveryQueue = workqueue.TypedRateLimitingInterface[deliveryKey]
type deliveryGate chan struct{}

func (g deliveryGate) Start(context.Context, deliveryQueue) error { return nil }
func (g deliveryGate) WaitForSync(ctx context.Context) error {
	select {
	case <-g:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestTypedControllerBuilder(t *testing.T) {
	t.Run("requires-a-named-watch-for-custom-keys", func(t *testing.T) {
		noop := reconcile.TypedFunc[deliveryKey](func(context.Context, deliveryKey) (reconcile.Result, error) { return reconcile.Result{}, nil })
		m := newBuilderManager(t)
		if err := builder.TypedControllerManagedBy[deliveryKey](m).WatchesRawSource(make(deliveryGate)).Complete(noop); err == nil || !strings.Contains(err.Error(), "Named()") {
			t.Fatalf("no name: %v", err)
		}
		// Upstream For() automatically generates reconcile.Request only.
		// Custom keys use Watches with a typed event handler instead.
		if err := builder.TypedControllerManagedBy[deliveryKey](m).For(&core.Pod{}).Complete(noop); err == nil || !strings.Contains(err.Error(), "reconcile.Request") {
			t.Fatalf("For custom keys: %v", err)
		}
	})
	for _, mode := range []string{"activated", "cancelled", "warmup"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := newBuilderManager(t)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				var seen []deliveryKey
				gate := make(deliveryGate)
				input := make(chan triggerEvent, 2)
				external := source.TypedChannel(input, handler.TypedFuncs[trigger, deliveryKey]{
					GenericFunc: func(_ context.Context, e triggerEvent, q deliveryQueue) {
						for i, k := range e.Object.Keys {
							q.Add(deliveryKey{k, i})
						}
					},
				}, source.WithBufferSize[trigger, deliveryKey](1), source.WithPredicates[trigger, deliveryKey](
					predicate.TypedFuncs[trigger]{GenericFunc: func(e triggerEvent) bool { return e.Object.Enabled }},
				))
				podHandler := handler.TypedFuncs[client.Object, deliveryKey]{
					CreateFunc: func(_ context.Context, e event.CreateEvent, q deliveryQueue) {
						for i := range 2 {
							q.Add(deliveryKey{e.Object.GetName(), i})
						}
					},
					DeleteFunc: func(_ context.Context, e event.DeleteEvent, q deliveryQueue) {
						q.Add(deliveryKey{e.Object.GetName(), -1})
					},
				}
				warm := mode == "warmup"
				err := builder.TypedControllerManagedBy[deliveryKey](m).Named("deliveries").
					WithOptions(controller.TypedOptions[deliveryKey]{MaxConcurrentReconciles: 1, CacheSyncTimeout: time.Minute, EnableWarmup: &warm}).
					WithEventFilter(predicate.NewPredicateFuncs(func(obj client.Object) bool { return obj.GetNamespace() == "dev" })).
					Watches(&core.Pod{}, podHandler, builder.WithPredicates(predicate.NewPredicateFuncs(func(obj client.Object) bool { return obj.GetLabels()["ready"] == "yes" }))).
					WatchesRawSource(gate).WatchesRawSource(external).
					Complete(reconcile.TypedFunc[deliveryKey](func(_ context.Context, key deliveryKey) (reconcile.Result, error) {
						seen = append(seen, key)
						return reconcile.Result{}, nil
					}))
				if err != nil || len(m.added) != 1 {
					t.Fatalf("complete: %v, registrations %d", err, len(m.added))
				}
				task := m.added[0]
				done := make(chan error, 1)
				start := func() { go func() { done <- task.Start(ctx) }() }
				if warm {
					go func() { done <- task.(interface{ Warmup(context.Context) error }).Warmup(ctx) }()
				} else {
					start()
				}
				synctest.Wait()
				if len(m.cache.ready) != 1 {
					t.Fatalf("got %d informers", len(m.cache.ready))
				}
				informer := <-m.cache.ready
				input <- triggerEvent{Object: trigger{false, []string{"ignored"}}}
				input <- triggerEvent{Object: trigger{true, []string{"external", "external", "another"}}}
				synctest.Wait()
				if len(input) != 0 || len(seen) != 0 {
					t.Fatalf("raw handler before sync: queued input %d, reconciled %v", len(input), seen)
				}
				pod := func(ns, name, label string) *core.Pod {
					return &core.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: map[string]string{"ready": label}}}
				}
				informer.Add(pod("dev", "ignored", "no"))
				informer.Add(pod("qa", "hidden", "yes"))
				informer.Add(pod("dev", "local", "yes"))
				synctest.Wait()
				if len(seen) != 0 {
					t.Fatalf("reconciled before sync %v", seen)
				}
				if mode == "cancelled" {
					cancel()
					if err := <-done; err == nil || !strings.Contains(err.Error(), "context canceled") {
						t.Fatalf("cancelled sync: %v", err)
					}
					if len(seen) != 0 {
						t.Fatalf("reconciled after cancelled sync: %v", seen)
					}
					return
				}
				close(gate)
				synctest.Wait()
				if warm {
					if err := <-done; err != nil {
						t.Fatal(err)
					}
					if len(seen) > 0 {
						t.Fatalf("started before leadership: %v", seen)
					}
					start()
					synctest.Wait()
				}
				want := []deliveryKey{{"external", 0}, {"external", 1}, {"another", 2}, {"local", 0}, {"local", 1}}
				if !slices.Equal(seen, want) {
					t.Fatalf("got %v, want %v", seen, want)
				}
				close(input)
				synctest.Wait()
				informer.Delete(pod("dev", "local", "yes"))
				synctest.Wait()
				if !slices.Equal(seen, append(want, deliveryKey{"local", -1})) {
					t.Fatalf("watch after raw EOF: %v", seen)
				}
				cancel()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}
