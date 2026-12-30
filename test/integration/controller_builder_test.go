//go:build offline

package integration

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllertest"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// The actual builder, controller, predicates, handlers and queue run locally.
// Publish each fake informer only after the controller installs its handler.
type observedInformer struct {
	*controllertest.FakeInformer
	object client.Object
	ready  chan<- *observedInformer
}

func (i *observedInformer) AddEventHandlerWithOptions(h toolscache.ResourceEventHandler, o toolscache.HandlerOptions) (toolscache.ResourceEventHandlerRegistration, error) {
	r, err := i.FakeInformer.AddEventHandlerWithOptions(h, o)
	if err == nil {
		i.ready <- i
	}
	return r, err
}

type builderCache struct {
	cache.Cache
	ready chan *observedInformer
}

func (c *builderCache) GetInformer(_ context.Context, obj client.Object, _ ...cache.InformerGetOption) (cache.Informer, error) {
	return &observedInformer{controllertest.NewFakeInformer(controllertest.Synced), obj, c.ready}, nil
}
func (c *builderCache) WaitForCacheSync(context.Context) bool { return true }

type builderManager struct {
	manager.Manager
	scheme  *runtime.Scheme
	cache   *builderCache
	added   []manager.Runnable
	failure error
}

func (m *builderManager) GetControllerOptions() config.Controller {
	// Controller names are a process-global registry in this dependency.
	// Avoid contaminating other independent offline tests or -count runs.
	skip := true
	return config.Controller{SkipNameValidation: &skip}
}
func (m *builderManager) GetLogger() logr.Logger     { return logr.Discard() }
func (m *builderManager) GetScheme() *runtime.Scheme { return m.scheme }
func (m *builderManager) GetCache() cache.Cache      { return m.cache }
func (m *builderManager) GetRESTMapper() meta.RESTMapper {
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{corev1.SchemeGroupVersion})
	mapper.Add(corev1.SchemeGroupVersion.WithKind("ConfigMap"), meta.RESTScopeNamespace)
	return mapper
}
func (m *builderManager) Add(r manager.Runnable) error {
	if m.failure != nil {
		return m.failure
	}
	m.added = append(m.added, r)
	return nil
}

func newBuilderManager(t *testing.T) *builderManager {
	t.Helper()
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return &builderManager{scheme: s, cache: &builderCache{ready: make(chan *observedInformer, 12)}}
}

func TestControllerBuilder(t *testing.T) {
	noop := reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
		return reconcile.Result{}, nil
	})
	t.Run("validation-before-registration", func(t *testing.T) {
		m := newBuilderManager(t)
		cases := []struct {
			b    *builder.Builder
			r    reconcile.Reconciler
			want string
		}{
			{builder.ControllerManagedBy(nil).For(&corev1.Pod{}), noop, "Manager"},
			{builder.ControllerManagedBy(m).For(&corev1.Pod{}), nil, "Reconciler"},
			{builder.ControllerManagedBy(m).For(&corev1.Pod{}).For(&corev1.Secret{}), noop, "only be called once"},
			{builder.ControllerManagedBy(m), noop, "For() or Named()"},
			{builder.ControllerManagedBy(m).For(&corev1.ConfigMap{}).WithOptions(controller.Options{Reconciler: noop}), noop, "WithOptions()"},
		}
		for _, tc := range cases {
			if err := tc.b.Complete(tc.r); err == nil || !strings.Contains(err.Error(), tc.want) || len(m.added) != 0 {
				t.Fatalf("want %q before registration, got %v, registrations %d", tc.want, err, len(m.added))
			}
		}
		m.failure = errors.New("manager rejected controller")
		err := builder.ControllerManagedBy(m).For(&corev1.ConfigMap{}).Complete(noop)
		if !errors.Is(err, m.failure) || len(m.added) != 0 {
			t.Fatalf("manager failure was lost: %v", err)
		}
	})
	t.Run("late-watch-error-is-after-add-upstream", func(t *testing.T) {
		// Record a limitation of this pinned builder, not a requirement for
		// implementations that can validate the complete declaration first.
		m := newBuilderManager(t)
		err := builder.ControllerManagedBy(m).Named("sample").Owns(&corev1.Pod{}).Complete(noop)
		if err == nil || !strings.Contains(err.Error(), "Owns()") || len(m.added) != 1 {
			t.Fatalf("expected late Owns validation, got %v, registrations %d", err, len(m.added))
		}
	})
	for _, name := range []string{"configmap", "custom"} {
		t.Run(name+"-root-owners-mappers-and-events", func(t *testing.T) {
			m := newBuilderManager(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			queueName := make(chan string, 1)
			results := make(chan reconcile.Request, 16)
			opts := controller.Options{MaxConcurrentReconciles: 1, CacheSyncTimeout: 2 * time.Second,
				NewQueue: func(name string, limiter workqueue.TypedRateLimiter[reconcile.Request]) workqueue.TypedRateLimitingInterface[reconcile.Request] {
					queueName <- name
					return workqueue.NewTypedRateLimitingQueue(limiter)
				},
			}
			mapper := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
				return []reconcile.Request{{NamespacedName: client.ObjectKey{Namespace: obj.GetNamespace(), Name: obj.GetLabels()["target"]}}}
			})
			events := handler.Funcs{DeleteFunc: func(_ context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
				q.Add(reconcile.Request{NamespacedName: client.ObjectKey{Namespace: e.Object.GetNamespace(), Name: "deleted-" + e.Object.GetName()}})
			}}
			b := builder.ControllerManagedBy(m).
				For(&corev1.ConfigMap{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
				Owns(&corev1.Secret{}).
				Owns(&corev1.Pod{}, builder.MatchEveryOwner).
				WatchesMetadata(&corev1.ServiceAccount{}, mapper, builder.WithPredicates(predicate.LabelChangedPredicate{})).
				Watches(&corev1.Service{}, events).
				WithOptions(opts)
			if name != "configmap" {
				b.Named(name)
			}
			if len(m.added) != 0 {
				t.Fatal("registration before completion")
			}
			err := b.Complete(reconcile.Func(func(_ context.Context, req reconcile.Request) (reconcile.Result, error) {
				results <- req
				return reconcile.Result{}, nil
			}))
			if err != nil || len(m.added) != 1 {
				t.Fatalf("completion: %v (%d controllers)", err, len(m.added))
			}
			stopped := make(chan error, 1)
			go func() { stopped <- m.added[0].Start(ctx) }()
			t.Cleanup(func() {
				cancel()
				select {
				case err := <-stopped:
					if err != nil {
						t.Error(err)
					}
				case <-time.After(5 * time.Second):
					t.Error("controller failed to stop")
				}
			})
			watches := make(map[string]*observedInformer)
			for range 5 {
				select {
				case i := <-m.cache.ready:
					if projected, ok := i.object.(*metav1.PartialObjectMetadata); ok {
						gvk := projected.GroupVersionKind()
						if gvk != corev1.SchemeGroupVersion.WithKind("ServiceAccount") {
							t.Fatalf("projected %v", gvk)
						}
						watches[gvk.Kind] = i
					} else {
						kinds, _, err := m.scheme.ObjectKinds(i.object)
						if err != nil {
							t.Fatal(err)
						}
						watches[kinds[0].Kind] = i
					}
				case <-ctx.Done():
					t.Fatal("informer setup timed out")
				}
			}
			for _, k := range []string{"ConfigMap", "Pod", "Secret", "Service", "ServiceAccount"} {
				if watches[k] == nil {
					t.Fatalf("missing watch %s", k)
				}
			}
			if _, ok := watches["ServiceAccount"].object.(*metav1.PartialObjectMetadata); !ok {
				t.Fatal("metadata watch received full object")
			}
			if got := <-queueName; got != name {
				t.Fatalf("queue %s, want %s", got, name)
			}
			expect := func(want string) {
				t.Helper()
				select {
				case req := <-results:
					if req.Name != want || req.Namespace != "dev" {
						t.Fatalf("request %v, want dev/%s", req, want)
					}
				case <-ctx.Done():
					t.Fatalf("missing request %s", want)
				}
			}
			meta := func(n string) metav1.ObjectMeta {
				return metav1.ObjectMeta{Name: n, Namespace: "dev", ResourceVersion: "1", Generation: 1}
			}
			root := &corev1.ConfigMap{ObjectMeta: meta("root")}
			watches["ConfigMap"].Add(root)
			expect("root")
			next := root.DeepCopy()
			next.ResourceVersion = "2"
			watches["ConfigMap"].Update(root, next)
			secret := &corev1.Secret{ObjectMeta: meta("s")}
			owner := metav1.OwnerReference{APIVersion: "v1", Kind: "ConfigMap", Name: "secondary", UID: "u"}
			secret.OwnerReferences = []metav1.OwnerReference{owner}
			watches["Secret"].Add(secret)
			controller := true
			secret = secret.DeepCopy()
			secret.OwnerReferences[0].Name = "controller"
			secret.OwnerReferences[0].Controller = &controller
			watches["Secret"].Add(secret)
			expect("controller")
			pod := &corev1.Pod{ObjectMeta: meta("p")}
			pod.OwnerReferences = []metav1.OwnerReference{owner}
			watches["Pod"].Add(pod)
			expect("secondary")
			sa := &metav1.PartialObjectMetadata{ObjectMeta: meta("sa")}
			sa.Labels = map[string]string{"target": "old"}
			sa.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("ServiceAccount"))
			newSA := sa.DeepCopy()
			newSA.ResourceVersion = "2"
			watches["ServiceAccount"].Update(sa, newSA)
			newSA = newSA.DeepCopy()
			newSA.Labels["target"] = "new"
			watches["ServiceAccount"].Update(sa, newSA)
			expect("old")
			expect("new")
			service := &corev1.Service{ObjectMeta: meta("svc")}
			watches["Service"].Add(service)
			watches["Service"].Delete(service)
			expect("deleted-svc")
			next.Generation++
			watches["ConfigMap"].Update(root, next)
			expect("root")
		})
	}
}
