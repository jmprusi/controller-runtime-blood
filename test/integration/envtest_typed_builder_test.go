//go:build envtest

package integration

import (
	"context"
	"fmt"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

type liveDelivery struct {
	name  string
	shard int
}
type liveDeliveryQueue = workqueue.TypedRateLimitingInterface[liveDelivery]

type liveTypedSync struct{ *liveSyncSource }

func (s liveTypedSync) Start(_ context.Context, q liveDeliveryQueue) error {
	for range 1024 {
		q.Add(liveDelivery{"pending", -1})
	}
	s.queued <- event.GenericEvent{Object: &core.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: s.ns, Name: "waiting"}}}
	return nil
}

// Builder on custom keys uses Named and Watches rather than For. The raw
// source owns its predicate and feeds the same typed workqueue as the
// object handlers. Both sources must respect WaitForSync.
func installTypedSource(mgr manager.Manager, gate *liveSyncSource) error {
	type inputEvent = event.TypedGenericEvent[liveFanoutEvent]
	input := make(chan inputEvent, 2)
	input <- inputEvent{Object: liveFanoutEvent{false, []string{"ignored"}}}
	input <- inputEvent{Object: liveFanoutEvent{true, []string{"external", "external"}}}
	close(input)
	external := source.TypedChannel(input, handler.TypedFuncs[liveFanoutEvent, liveDelivery]{
		GenericFunc: func(_ context.Context, e inputEvent, q liveDeliveryQueue) {
			for i, key := range e.Object.Keys {
				q.Add(liveDelivery{key, i})
			}
		},
	}, source.WithBufferSize[liveFanoutEvent, liveDelivery](1), source.WithPredicates[liveFanoutEvent, liveDelivery](
		predicate.TypedFuncs[liveFanoutEvent]{GenericFunc: func(e inputEvent) bool { return e.Object.Enabled }},
	))
	watch := handler.TypedFuncs[client.Object, liveDelivery]{
		CreateFunc: func(_ context.Context, e event.CreateEvent, q liveDeliveryQueue) {
			for i := range 2 {
				q.Add(liveDelivery{e.Object.GetName(), i})
			}
		},
		DeleteFunc: func(_ context.Context, e event.DeleteEvent, q liveDeliveryQueue) {
			q.Add(liveDelivery{e.Object.GetName(), -1})
		},
	}
	return builder.TypedControllerManagedBy[liveDelivery](mgr).Named("gated").
		WithOptions(controller.TypedOptions[liveDelivery]{MaxConcurrentReconciles: 1, SkipNameValidation: new(true)}).
		Watches(&core.ConfigMap{}, watch, builder.WithPredicates(predicate.NewPredicateFuncs(func(obj client.Object) bool { return obj.GetName() != "filtered" }))).
		WatchesRawSource(liveTypedSync{gate}).WatchesRawSource(external).
		Complete(reconcile.TypedFunc[liveDelivery](func(ctx context.Context, k liveDelivery) (reconcile.Result, error) {
			shard := fmt.Sprint(k.shard)
			if k.shard < 0 {
				shard = "gone"
			}
			ns, ok := ctx.Value(fanoutContextKey{}).(string)
			if !ok || ns != gate.ns {
				return reconcile.Result{}, fmt.Errorf("missing typed manager context")
			}
			key := client.ObjectKey{Namespace: ns, Name: "gated-" + k.name + "-" + shard}
			return reconcile.Result{}, client.IgnoreNotFound(mgr.GetAPIReader().Get(ctx, key, &core.ConfigMap{}))
		}))
}
