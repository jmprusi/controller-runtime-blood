//go:build offline

package integration

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// Only supply the third-party notification boundary. The source, event
// adapter, predicate chain, workqueue and controller are all upstream.
type foreignInformer struct {
	cache.Informer
	reject  error
	handler toolscache.ResourceEventHandler
	reg     foreignRegistration
	removed int
}

type foreignRegistration struct {
	toolscache.ResourceEventHandlerRegistration
	syncChecks int
}

func (r *foreignRegistration) HasSynced() bool { r.syncChecks++; return false }

func (f *foreignInformer) AddEventHandlerWithOptions(h toolscache.ResourceEventHandler, _ toolscache.HandlerOptions) (toolscache.ResourceEventHandlerRegistration, error) {
	if f.reject != nil {
		return nil, f.reject
	}
	if f.handler != nil {
		return nil, errors.New("already attached")
	}
	f.handler = h
	return &f.reg, nil
}

func (f *foreignInformer) RemoveEventHandler(r toolscache.ResourceEventHandlerRegistration) error {
	if r != &f.reg || f.handler == nil {
		return errors.New("unknown registration")
	}
	f.handler = nil
	f.removed++
	return nil
}

func TestInformerSource(t *testing.T) {
	t.Run("event-images-predicates-and-tombstones", func(t *testing.T) {
		q := newTriggerQueue()
		defer q.ShutDown()
		f := &foreignInformer{}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var second []string
		var calls []context.Context
		src := &source.TypedInformer[*corev1.ConfigMap, string]{
			Informer: f,
			Predicates: []predicate.TypedPredicate[*corev1.ConfigMap]{
				predicate.TypedFuncs[*corev1.ConfigMap]{
					CreateFunc: func(e event.TypedCreateEvent[*corev1.ConfigMap]) bool { return e.Object.Name != "hidden" },
					UpdateFunc: func(e event.TypedUpdateEvent[*corev1.ConfigMap]) bool {
						return e.ObjectOld.ResourceVersion != e.ObjectNew.ResourceVersion
					},
					DeleteFunc: func(e event.TypedDeleteEvent[*corev1.ConfigMap]) bool { return e.Object.Name != "protected" },
				},
				predicate.TypedFuncs[*corev1.ConfigMap]{
					CreateFunc: func(e event.TypedCreateEvent[*corev1.ConfigMap]) bool {
						second = append(second, e.Object.Name)
						return e.Object.Name != "skip"
					},
				},
			},
			Handler: handler.TypedFuncs[*corev1.ConfigMap, string]{
				CreateFunc: func(ctx context.Context, e event.TypedCreateEvent[*corev1.ConfigMap], q triggerQueue) {
					if ctx.Err() != nil {
						t.Error("cancelled before handling")
					}
					calls = append(calls, ctx)
					if e.IsInInitialList {
						q.Add("initial-" + e.Object.Name)
					} else {
						q.Add("add-" + e.Object.Name)
					}
				},
				UpdateFunc: func(ctx context.Context, e event.TypedUpdateEvent[*corev1.ConfigMap], q triggerQueue) {
					calls = append(calls, ctx)
					q.Add("old-" + e.ObjectOld.ResourceVersion)
					q.Add("new-" + e.ObjectNew.ResourceVersion)
				},
				DeleteFunc: func(ctx context.Context, e event.TypedDeleteEvent[*corev1.ConfigMap], q triggerQueue) {
					calls = append(calls, ctx)
					if e.DeleteStateUnknown {
						q.Add("lost-" + e.Object.Name)
					} else {
						q.Add("delete-" + e.Object.Name)
					}
				},
			},
		}
		if err := src.Start(ctx, q); err != nil {
			t.Fatal(err)
		}
		if _, ok := any(src).(source.TypedSyncingSource[string]); ok || f.handler == nil || f.reg.syncChecks != 0 {
			t.Fatal("external informer should attach without waiting for cache sync")
		}
		obj := func(name, rv string) *corev1.ConfigMap {
			return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, ResourceVersion: rv}}
		}
		f.handler.OnAdd(obj("alpha", "1"), true)
		f.handler.OnAdd(obj("hidden", "1"), true)
		f.handler.OnAdd(obj("skip", "1"), false)
		f.handler.OnAdd(obj("beta", "1"), false)
		f.handler.OnUpdate(obj("alpha", "1"), obj("alpha", "1"))
		f.handler.OnUpdate(obj("alpha", "1"), obj("alpha", "2"))
		f.handler.OnDelete(obj("protected", "1"))
		f.handler.OnDelete(obj("beta", "1"))
		f.handler.OnDelete(toolscache.DeletedFinalStateUnknown{Key: "alpha", Obj: obj("alpha", "2")})
		if !slices.Equal(second, []string{"alpha", "skip", "beta"}) || len(calls) != 5 {
			t.Fatalf("predicates %v, handlers %d", second, len(calls))
		}
		checkTriggerKeys(t, q, "initial-alpha", "add-beta", "old-1", "new-2", "delete-beta", "lost-alpha")
		for _, call := range calls {
			if !errors.Is(call.Err(), context.Canceled) {
				t.Fatal("handler retained an active context")
			}
		}
		cancel()
		// v0.25.3 leaves removal to the external informer owner. The
		// scoped Blood adapter can release the subscription directly.
		if f.removed != 0 || f.handler == nil {
			t.Fatal("unexpected automatic removal")
		}
		if err := f.RemoveEventHandler(&f.reg); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("application-defined-payload", func(t *testing.T) {
		type job struct{ Key string }
		f := &foreignInformer{}
		q := newTriggerQueue()
		defer q.ShutDown()
		src := &source.TypedInformer[job, string]{Informer: f, Handler: handler.TypedFuncs[job, string]{
			CreateFunc: func(_ context.Context, e event.TypedCreateEvent[job], q triggerQueue) {
				q.Add("create-" + e.Object.Key)
			},
			UpdateFunc: func(_ context.Context, e event.TypedUpdateEvent[job], q triggerQueue) {
				q.Add(e.ObjectOld.Key + "-" + e.ObjectNew.Key)
			},
			DeleteFunc: func(_ context.Context, e event.TypedDeleteEvent[job], q triggerQueue) {
				if e.DeleteStateUnknown {
					q.Add("lost-" + e.Object.Key)
				} else {
					q.Add("delete-" + e.Object.Key)
				}
			},
		}}
		if err := src.Start(t.Context(), q); err != nil {
			t.Fatal(err)
		}
		f.handler.OnAdd(job{"a"}, true)
		f.handler.OnUpdate(job{"a"}, job{"b"})
		// Upstream identifies non-client.Object deletions as tombstones,
		// thereby ignoring a direct delete for this particular payload.
		f.handler.OnDelete(job{"b"})
		f.handler.OnDelete(toolscache.DeletedFinalStateUnknown{Key: "b", Obj: job{"b"}})
		f.handler.OnDelete(toolscache.DeletedFinalStateUnknown{Key: "bad", Obj: "wrong type"})
		checkTriggerKeys(t, q, "create-a", "a-b", "lost-b")
	})
	t.Run("late-watch-and-start-rejection", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var seen []string
			ctl := syncController(t, false, &seen)
			done := make(chan error, 1)
			go func() { done <- ctl.Start(ctx) }()
			synctest.Wait()
			refused := errors.New("source rejected")
			f := &foreignInformer{reject: refused}
			src := &source.TypedInformer[string, string]{Informer: f, Handler: handler.TypedFuncs[string, string]{
				CreateFunc: func(_ context.Context, e event.TypedCreateEvent[string], q triggerQueue) { q.Add(e.Object) },
			}}
			if err := ctl.Watch(src); !errors.Is(err, refused) || f.handler != nil {
				t.Fatalf("watch error %v", err)
			}
			f.reject = nil
			if err := ctl.Watch(src); err != nil {
				t.Fatal(err)
			}
			if f.handler == nil || f.reg.syncChecks != 0 {
				t.Fatal("not attached at Watch return")
			}
			f.handler.OnAdd("first", true)
			synctest.Wait()
			if !slices.Equal(seen, []string{"first"}) {
				t.Fatalf("late dispatch %v", seen)
			}
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	})
}
