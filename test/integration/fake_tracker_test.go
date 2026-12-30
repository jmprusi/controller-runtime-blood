//go:build offline

package integration

import (
	"context"
	"errors"
	"fmt"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/watch"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// WithObjectTracker shares committed images and watch delivery. Each builder
// wraps that store in its own versioned client, options and interceptors.
// The Go write lock is per client, so test stale reads in deterministic order,
// not by assuming an atomic compare-and-swap between concurrent Go clients.
func TestFakeTracker(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{corev1.SchemeGroupVersion})
	mapper.Add(corev1.SchemeGroupVersion.WithKind("Pod"), meta.RESTScopeNamespace)
	newTracker := func() clienttesting.ObjectTracker {
		return clienttesting.NewObjectTracker(scheme, serializer.NewCodecFactory(scheme).UniversalDecoder())
	}
	build := func(store clienttesting.ObjectTracker) *fake.ClientBuilder {
		return fake.NewClientBuilder().WithScheme(scheme).WithRESTMapper(mapper).WithObjectTracker(store)
	}
	key := client.ObjectKey{Namespace: "dev", Name: "a"}
	pod := func() *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, UID: "original"}}
	}
	t.Run("independent-wrappers-one-history", func(t *testing.T) {
		ctx := t.Context()
		store := newTracker()
		denied := errors.New("protected")
		checks := 0
		restricted := build(store).WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
				checks++
				return denied
			},
		}).Build()
		writer := build(store).Build()
		reader := build(store).Build()
		watchAll := watchPod(t, reader)
		watchDev := watchPod(t, restricted, client.InNamespace("dev"))
		dry := client.NewDryRunClient(client.NewNamespacedClient(restricted, key.Namespace))
		preview := pod()
		preview.Namespace = ""
		if err := dry.Create(ctx, preview); err != nil {
			t.Fatal(err)
		}
		if err := writer.Get(ctx, key, &corev1.Pod{}); !apierrors.IsNotFound(err) {
			t.Fatalf("dry run persisted: %v", err)
		}
		quietWatch(t, watchAll)
		quietWatch(t, watchDev)
		if err := writer.Create(ctx, pod()); err != nil {
			t.Fatal(err)
		}
		added := nextPod(t, watchDev, watch.Added, "dev", "a")
		stale := nextPod(t, watchAll, watch.Added, "dev", "a")
		got := &corev1.Pod{}
		if err := restricted.Get(ctx, key, got); err != nil {
			t.Fatal(err)
		}
		if got.UID != added.UID || got.ResourceVersion == "" || got.ResourceVersion != stale.ResourceVersion {
			t.Fatal("different identity across clients")
		}
		got.Labels = map[string]string{"writer": "second"}
		if err := restricted.Update(ctx, got); err != nil {
			t.Fatal(err)
		}
		updated := nextPod(t, watchAll, watch.Modified, "dev", "a")
		if updated.ResourceVersion == stale.ResourceVersion || updated.ResourceVersion != got.ResourceVersion || updated.Labels["writer"] != "second" {
			t.Fatal("missing committed revision")
		}
		nextPod(t, watchDev, watch.Modified, "dev", "a")
		stale.Labels = map[string]string{"writer": "stale"}
		if err := writer.Update(ctx, stale); !apierrors.IsConflict(err) {
			t.Fatalf("expected stale update conflict: %v", err)
		}
		if err := restricted.Delete(ctx, updated); !errors.Is(err, denied) || checks != 1 {
			t.Fatalf("missing client-local interceptor: %v", err)
		}
		if err := client.NewDryRunClient(writer).Delete(ctx, updated); err != nil {
			t.Fatal(err)
		}
		quietWatch(t, watchAll)
		quietWatch(t, watchDev)
		fresh := build(store).Build()
		latest := &corev1.Pod{}
		if err := fresh.Get(ctx, key, latest); err != nil || latest.ResourceVersion != updated.ResourceVersion || latest.Labels["writer"] != "second" {
			t.Fatalf("failed writes leaked: %v", err)
		}
		if err := build(newTracker()).Build().Get(ctx, key, &corev1.Pod{}); !apierrors.IsNotFound(err) {
			t.Fatalf("distinct tracker shared data: %v", err)
		}
		watchDev.Stop()
		if err := writer.Delete(ctx, latest); err != nil {
			t.Fatal(err)
		}
		if deleted := nextPod(t, watchAll, watch.Deleted, "dev", "a"); deleted.ResourceVersion != latest.ResourceVersion || checks != 1 {
			t.Fatal("wrong final event or interceptor leakage")
		}
		if err := reader.Get(ctx, key, &corev1.Pod{}); !apierrors.IsNotFound(err) {
			t.Fatalf("delete not shared: %v", err)
		}
	})
	t.Run("parallel-distinct-writers", func(t *testing.T) {
		ctx := t.Context()
		store := newTracker()
		a, b := build(store).Build(), build(store).Build()
		observe := watchPod(t, build(store).Build())
		results := make(chan error, 2)
		for i, c := range []client.Client{a, b} {
			go func() {
				o := pod()
				o.Name = fmt.Sprintf("job-%d", i)
				o.UID = ""
				results <- c.Create(ctx, o)
			}()
		}
		for range 2 {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		for range 2 {
			select {
			case e := <-observe.ResultChan():
				if e.Type != watch.Added {
					t.Fatalf("unexpected %s", e.Type)
				}
			default:
				t.Fatal("missing event")
			}
		}
		for _, c := range []client.Client{a, b} {
			list := &corev1.PodList{}
			if err := c.List(ctx, list, client.InNamespace("dev")); err != nil || len(list.Items) != 2 {
				t.Fatalf("lost shared commits: %v", err)
			}
		}
		quietWatch(t, observe)
	})
}
