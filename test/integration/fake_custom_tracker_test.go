//go:build offline

package integration

import (
	"context"
	"fmt"
	"testing"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// Route one namespace to independent storage, with failures injected below
// the client's defaulting and optimistic concurrency checks. GET/LIST and
// watches have to use the same backing shard as writes.
type shardTracker struct {
	clienttesting.ObjectTracker
	shard   clienttesting.ObjectTracker
	commits []string
}

func (s *shardTracker) backend(namespace string) clienttesting.ObjectTracker {
	if namespace == "dev" {
		return s.shard
	}
	return s.ObjectTracker
}

func (s *shardTracker) Get(gvr schema.GroupVersionResource, ns, name string, opts ...metav1.GetOptions) (runtime.Object, error) {
	if name == "unavailable" {
		return nil, apierrors.NewServiceUnavailable("read failed")
	}
	return s.backend(ns).Get(gvr, ns, name, opts...)
}

func (s *shardTracker) List(gvr schema.GroupVersionResource, gvk schema.GroupVersionKind, ns string, opts ...metav1.ListOptions) (runtime.Object, error) {
	if ns == "offline" {
		return nil, apierrors.NewServiceUnavailable("list failed")
	}
	if ns != "" {
		return s.backend(ns).List(gvr, gvk, ns, opts...)
	}
	out := &core.PodList{}
	for _, store := range []clienttesting.ObjectTracker{s.ObjectTracker, s.shard} {
		page, err := store.List(gvr, gvk, ns, opts...)
		if err != nil {
			return nil, err
		}
		out.Items = append(out.Items, page.(*core.PodList).Items...)
	}
	return out, nil
}

func (s *shardTracker) Watch(gvr schema.GroupVersionResource, ns string, opts ...metav1.ListOptions) (watch.Interface, error) {
	if ns == "offline" {
		return nil, apierrors.NewServiceUnavailable("watch failed")
	}
	return s.backend(ns).Watch(gvr, ns, opts...)
}

func (s *shardTracker) saving(verb string, obj runtime.Object) error {
	row := obj.(*core.Pod)
	if row.ResourceVersion == "" {
		return fmt.Errorf("%s reached backing store without a version", verb)
	}
	s.commits = append(s.commits, verb+"-"+row.Name)
	if row.Labels["reject"] == "yes" {
		return apierrors.NewServiceUnavailable("save failed")
	}
	return nil
}

func (s *shardTracker) Create(gvr schema.GroupVersionResource, obj runtime.Object, ns string, opts ...metav1.CreateOptions) error {
	if err := s.saving("create", obj); err != nil {
		return err
	}
	return s.backend(ns).Create(gvr, obj, ns, opts...)
}

func (s *shardTracker) Update(gvr schema.GroupVersionResource, obj runtime.Object, ns string, opts ...metav1.UpdateOptions) error {
	if err := s.saving("update", obj); err != nil {
		return err
	}
	return s.backend(ns).Update(gvr, obj, ns, opts...)
}

func (s *shardTracker) Patch(gvr schema.GroupVersionResource, obj runtime.Object, ns string, opts ...metav1.PatchOptions) error {
	if err := s.saving("patch", obj); err != nil {
		return err
	}
	return s.backend(ns).Patch(gvr, obj, ns, opts...)
}

func (s *shardTracker) Delete(gvr schema.GroupVersionResource, ns, name string, opts ...metav1.DeleteOptions) error {
	if name == "protected" {
		return apierrors.NewForbidden(gvr.GroupResource(), name, fmt.Errorf("protected"))
	}
	return s.backend(ns).Delete(gvr, ns, name, opts...)
}

func TestFakeCustomTracker(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := core.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{core.SchemeGroupVersion})
	mapper.Add(core.SchemeGroupVersion.WithKind("Pod"), meta.RESTScopeNamespace)
	store := func() clienttesting.ObjectTracker {
		return clienttesting.NewObjectTracker(scheme, serializer.NewCodecFactory(scheme).UniversalDecoder())
	}
	tracker := &shardTracker{ObjectTracker: store(), shard: store()}
	build := func() *fake.ClientBuilder {
		return fake.NewClientBuilder().WithScheme(scheme).WithRESTMapper(mapper).WithObjectTracker(tracker)
	}
	writer, reader := build().Build(), build().Build()
	ctx := t.Context()
	pod := func(ns, name string) *core.Pod {
		return &core.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(ns + "-" + name), Labels: map[string]string{"tier": "blue"}}}
	}
	dev := watchPod(t, reader, client.InNamespace("dev"))
	prod := watchPod(t, writer, client.InNamespace("prod"))
	if _, err := reader.Watch(ctx, &core.PodList{}, client.InNamespace("offline")); !apierrors.IsServiceUnavailable(err) {
		t.Fatalf("watch admission: %v", err)
	}
	if err := reader.List(ctx, &core.PodList{}, client.InNamespace("offline")); !apierrors.IsServiceUnavailable(err) {
		t.Fatalf("list admission: %v", err)
	}
	if err := reader.Get(ctx, client.ObjectKey{Namespace: "dev", Name: "unavailable"}, &core.Pod{}); !apierrors.IsServiceUnavailable(err) {
		t.Fatalf("get admission: %v", err)
	}
	denied := pod("dev", "denied")
	denied.Labels["reject"] = "yes"
	if err := writer.Create(ctx, denied); !apierrors.IsServiceUnavailable(err) {
		t.Fatalf("create: %v", err)
	}
	if err := reader.Get(ctx, client.ObjectKeyFromObject(denied), &core.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("rejected create persisted: %v", err)
	}
	checks := len(tracker.commits)
	short := build().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error { return nil },
	}).Build()
	if err := short.Create(ctx, pod("dev", "short")); err != nil {
		t.Fatal(err)
	}
	if err := writer.Create(ctx, pod("dev", "preview"), client.DryRunAll); err != nil || len(tracker.commits) != checks {
		t.Fatalf("preview or interceptor reached storage: %v, %v", err, tracker.commits)
	}
	quietWatch(t, dev)
	obj := pod("dev", "a")
	if err := writer.Create(ctx, obj); err != nil {
		t.Fatal(err)
	}
	stale := nextPod(t, dev, watch.Added, "dev", "a")
	gvr := core.SchemeGroupVersion.WithResource("pods")
	if _, err := tracker.ObjectTracker.Get(gvr, "dev", "a"); !apierrors.IsNotFound(err) {
		t.Fatalf("unexpected second copy: %v", err)
	}
	if _, err := tracker.shard.Get(gvr, "dev", "a"); err != nil {
		t.Fatal(err)
	}
	if err := writer.Create(ctx, pod("prod", "a")); err != nil {
		t.Fatal(err)
	}
	nextPod(t, prod, watch.Added, "prod", "a")
	obj.Labels["tier"] = "green"
	if err := reader.Update(ctx, obj); err != nil {
		t.Fatal(err)
	}
	nextPod(t, dev, watch.Modified, "dev", "a")
	checks = len(tracker.commits)
	if err := writer.Update(ctx, stale); !apierrors.IsConflict(err) || len(tracker.commits) != checks {
		t.Fatalf("stale writer reached storage: %v, %v", err, tracker.commits)
	}
	deny := client.RawPatch(types.MergePatchType, []byte(`{"metadata":{"labels":{"reject":"yes"}}}`))
	if err := writer.Patch(ctx, obj, deny); !apierrors.IsServiceUnavailable(err) {
		t.Fatalf("merged object denial: %v", err)
	}
	quietWatch(t, dev)
	fresh := &core.Pod{}
	if err := reader.Get(ctx, client.ObjectKeyFromObject(obj), fresh); err != nil || fresh.ResourceVersion != obj.ResourceVersion || fresh.Labels["reject"] != "" || fresh.Labels["tier"] != "green" {
		t.Fatalf("failed commit affected stored image: %v, %v", err, fresh)
	}
	all := &core.PodList{}
	if err := reader.List(ctx, all); err != nil || len(all.Items) != 2 {
		t.Fatalf("combined shard result: %v, %d", err, len(all.Items))
	}
	if err := reader.List(ctx, all, client.MatchingLabels{"tier": "green"}); err != nil || len(all.Items) != 1 || all.Items[0].Namespace != "dev" {
		t.Fatalf("selection over backend data: %v, %v", err, all.Items)
	}
	protected := pod("dev", "protected")
	if err := reader.Create(ctx, protected); err != nil {
		t.Fatal(err)
	}
	nextPod(t, dev, watch.Added, "dev", "protected")
	if err := writer.Delete(ctx, protected); !apierrors.IsForbidden(err) {
		t.Fatalf("delete: %v", err)
	}
	quietWatch(t, dev)
	if err := writer.Delete(ctx, fresh); err != nil {
		t.Fatal(err)
	}
	nextPod(t, dev, watch.Deleted, "dev", "a")
	quietWatch(t, prod)
}
