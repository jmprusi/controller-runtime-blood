//go:build offline

package integration

import (
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/util/managedfields"
	"k8s.io/apimachinery/pkg/watch"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type customApplyTracker struct {
	clienttesting.ObjectTracker
	reject  bool
	calls   int
	manager string
	force   bool
}

func (s *customApplyTracker) Apply(gvr schema.GroupVersionResource, obj runtime.Object, ns string, opts ...metav1.PatchOptions) error {
	s.calls++
	if gvr != applyGVK.GroupVersion().WithResource("widgets") || ns != "dev" || obj.(metav1.Object).GetName() != "sample" || len(opts) != 1 {
		return errors.New("wrong tracker Apply target or options")
	}
	s.manager = opts[0].FieldManager
	s.force = opts[0].Force != nil && *opts[0].Force
	if s.reject {
		return apierrors.NewForbidden(gvr.GroupResource(), "sample", errors.New("apply denied by tracker"))
	}
	return s.ObjectTracker.Apply(gvr, obj, ns, opts...)
}

func TestFakeCustomApply(t *testing.T) {
	// WithTypeConverters conflicts with WithObjectTracker. Configure
	// structured-merge ownership on the injected tracker itself.
	open := func(t *testing.T, status bool) (client.WithWatch, client.WithWatch, *customApplyTracker, watch.Interface) {
		t.Helper()
		s := runtime.NewScheme()
		list := &unstructured.UnstructuredList{}
		list.SetGroupVersionKind(applyGVK.GroupVersion().WithKind("WidgetList"))
		s.AddKnownTypeWithName(applyGVK, applyWidget())
		s.AddKnownTypeWithName(list.GroupVersionKind(), list)
		decoder := serializer.NewCodecFactory(s).UniversalDecoder()
		tracker := &customApplyTracker{ObjectTracker: clienttesting.NewFieldManagedObjectTracker(s, decoder, managedfields.NewDeducedTypeConverter())}
		newClient := func() *fake.ClientBuilder {
			b := fake.NewClientBuilder().WithScheme(s).WithObjectTracker(tracker)
			if status {
				b.WithStatusSubresource(applyWidget())
			}
			return b
		}
		writer, reader := newClient().Build(), newClient().WithReturnManagedFields().Build()
		w, err := reader.Watch(t.Context(), list, client.InNamespace("dev"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(w.Stop)
		return writer, reader, tracker, w
	}
	t.Run("shared-ownership-and-force", func(t *testing.T) {
		writer, reader, s, w := open(t, false)
		desired := applyWidget()
		desired.Object["spec"] = map[string]any{"color": "blue", "keep": "yes"}
		if err := writer.Apply(t.Context(), client.ApplyConfigurationFromUnstructured(desired), client.FieldOwner("alice")); err != nil {
			t.Fatal(err)
		}
		if s.calls != 1 || s.manager != "alice" || s.force {
			t.Fatalf("create not routed to Apply: %+v", s)
		}
		appliedEvent(t, w, watch.Added)
		own := map[string]string{"Apply/alice": `{"f:spec":{".":{},"f:color":{},"f:keep":{}}}`}
		checkManagedReads(t, reader, own)
		checkManagedReads(t, writer, nil)
		const red = `{"spec":{"color":"red"}}`
		if err := patchApply(t, reader, "bob", red, false, false, false); !apierrors.IsConflict(err) || s.calls != 2 || s.manager != "bob" || s.force {
			t.Fatalf("want conflict in second client's tracker, got %v, %+v", err, s)
		}
		quietWatch(t, w)
		appliedState(t, writer, `{"spec":{"color":"blue","keep":"yes"}}`)
		checkManagedReads(t, reader, own)
		if err := patchApply(t, reader, "bob", red, false, true, false); err != nil {
			t.Fatal(err)
		}
		if s.calls != 3 || s.manager != "bob" || !s.force {
			t.Fatalf("force not forwarded: %+v", s)
		}
		appliedEvent(t, w, watch.Modified)
		own["Apply/alice"] = `{"f:spec":{".":{},"f:keep":{}}}`
		own["Apply/bob"] = `{"f:spec":{".":{},"f:color":{}}}`
		checkManagedReads(t, reader, own)
		appliedState(t, writer, `{"spec":{"color":"red","keep":"yes"}}`)
		if err := patchApply(t, writer, "alice", `{}`, false, false, false); err != nil {
			t.Fatal(err)
		}
		appliedEvent(t, w, watch.Modified)
		delete(own, "Apply/alice")
		checkManagedReads(t, reader, own)
		appliedState(t, writer, red)
		if err := writer.Delete(t.Context(), applyWidget()); err != nil {
			t.Fatal(err)
		}
		appliedEvent(t, w, watch.Deleted)
		if err := patchApply(t, reader, "alice", `{"spec":{"color":"new"}}`, false, false, false); err != nil {
			t.Fatal(err)
		}
		appliedEvent(t, w, watch.Added)
		checkManagedReads(t, reader, map[string]string{"Apply/alice": own["Apply/bob"]})
		quietWatch(t, w)
	})
	t.Run("denied-invalid-stale-and-dry-run", func(t *testing.T) {
		writer, reader, s, w := open(t, false)
		const desired = `{"spec":{"value":"first"}}`
		s.reject = true
		if err := patchApply(t, writer, "a", desired, false, false, false); !apierrors.IsForbidden(err) || s.calls != 1 {
			t.Fatalf("rejected create: %v, calls %d", err, s.calls)
		}
		if err := patchApply(t, writer, "a", desired, false, false, true); err != nil {
			t.Fatal(err)
		}
		if err := patchApply(t, writer, "", desired, false, false, false); !apierrors.IsInvalid(err) {
			t.Fatalf("missing manager: %v", err)
		}
		if err := reader.Get(t.Context(), client.ObjectKeyFromObject(applyWidget()), applyWidget()); !apierrors.IsNotFound(err) || s.calls != 1 {
			t.Fatalf("failed create persisted or invalid/dry apply reached tracker: %v, calls %d", err, s.calls)
		}
		quietWatch(t, w)
		s.reject = false
		create := applyWidget()
		create.Object["spec"] = map[string]any{"value": "first"}
		if err := writer.Apply(t.Context(), client.ApplyConfigurationFromUnstructured(create), client.FieldOwner("a")); err != nil {
			t.Fatal(err)
		}
		appliedEvent(t, w, watch.Added)
		before := applyWidget()
		key := client.ObjectKeyFromObject(before)
		if err := reader.Get(t.Context(), key, before); err != nil || before.GetResourceVersion() == "" {
			t.Fatalf("expected a stored revision after apply: %v, %v", before, err)
		}
		s.reject = true
		const overwrite = `{"spec":{"value":"second"}}`
		if err := patchApply(t, reader, "b", overwrite, false, true, true); err != nil {
			t.Fatal(err)
		}
		const stale = `{"metadata":{"resourceVersion":"999"},"spec":{"value":"stale"}}`
		if err := patchApply(t, reader, "b", stale, false, true, false); !apierrors.IsConflict(err) || s.calls != 2 {
			t.Fatalf("stale or dry run reached Apply: %v, calls %d", err, s.calls)
		}
		if err := patchApply(t, reader, "b", overwrite, false, true, false); !apierrors.IsForbidden(err) || s.calls != 3 || !s.force {
			t.Fatalf("denied force: %v, %+v", err, s)
		}
		after := applyWidget()
		if err := reader.Get(t.Context(), key, after); err != nil || after.GetResourceVersion() != before.GetResourceVersion() {
			t.Fatalf("persisted revision: %v %v", after, err)
		}
		checkManagedReads(t, reader, map[string]string{"Apply/a": `{"f:spec":{".":{},"f:value":{}}}`})
		appliedState(t, reader, desired)
		quietWatch(t, w)
	})
	t.Run("status", func(t *testing.T) {
		writer, reader, s, w := open(t, true)
		if err := patchApply(t, writer, "writer", `{"spec":{"v":"kept"},"status":{"phase":"ignore"}}`, false, false, false); err != nil {
			t.Fatal(err)
		}
		appliedEvent(t, w, watch.Added)
		appliedState(t, reader, `{"spec":{"v":"kept"}}`)
		const update = `{"spec":{"v":"ignore"},"status":{"phase":"ready"}}`
		s.reject = true
		if err := patchApply(t, reader, "observer", update, true, false, false); !apierrors.IsForbidden(err) || s.manager != "observer" {
			t.Fatalf("denied status: %v, %+v", err, s)
		}
		quietWatch(t, w)
		appliedState(t, reader, `{"spec":{"v":"kept"}}`)
		s.reject = false
		if err := patchApply(t, reader, "observer", update, true, false, false); err != nil {
			t.Fatal(err)
		}
		appliedEvent(t, w, watch.Modified)
		const change = `{"status":{"phase":"other"}}`
		if err := patchApply(t, writer, "another", change, true, false, false); !apierrors.IsConflict(err) {
			t.Fatalf("status ownership: %v", err)
		}
		quietWatch(t, w)
		appliedState(t, writer, `{"spec":{"v":"kept"},"status":{"phase":"ready"}}`)
		if err := patchApply(t, writer, "another", change, true, true, false); err != nil {
			t.Fatal(err)
		}
		appliedEvent(t, w, watch.Modified)
		appliedState(t, reader, `{"spec":{"v":"kept"},"status":{"phase":"other"}}`)
		quietWatch(t, w)
	})
}
