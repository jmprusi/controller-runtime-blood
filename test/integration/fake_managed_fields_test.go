//go:build offline

package integration

import (
	"encoding/json"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"reflect"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/managedfields"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func managedClient(t *testing.T, expose, status bool) client.WithWatch {
	t.Helper()
	s := runtime.NewScheme()
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(applyGVK.GroupVersion().WithKind("WidgetList"))
	s.AddKnownTypeWithName(applyGVK, applyWidget())
	s.AddKnownTypeWithName(list.GroupVersionKind(), list)
	b := fake.NewClientBuilder().WithScheme(s).WithTypeConverters(managedfields.NewDeducedTypeConverter())
	if expose {
		b.WithReturnManagedFields()
	}
	if status {
		b.WithStatusSubresource(applyWidget())
	}
	return b.Build()
}

func managedPatch(t *testing.T, api client.WithWatch, manager, body string, status, force, dry bool) *unstructured.Unstructured {
	t.Helper()
	desired := applyWidget()
	if err := json.Unmarshal([]byte(body), &desired.Object); err != nil {
		t.Fatal(err)
	}
	desired.SetName("sample")
	desired.SetNamespace("dev")
	desired.SetGroupVersionKind(applyGVK)
	raw, err := json.Marshal(desired)
	if err != nil {
		t.Fatal(err)
	}
	opts := client.PatchOptions{FieldManager: manager, Force: &force}
	if dry {
		opts.DryRun = []string{"All"}
	}
	patch := client.RawPatch(types.ApplyPatchType, raw)
	result := applyWidget()
	if status {
		err = api.Status().Patch(t.Context(), result, patch, &client.SubResourcePatchOptions{PatchOptions: opts})
	} else {
		err = api.Patch(t.Context(), result, patch, &opts)
	}
	if err != nil {
		t.Fatal(err)
	}
	return result
}

// FieldsV1 is a set. Compare the trees without imposing ordering on entries
// or recording wall-clock timestamps.
func expectOwnership(t *testing.T, obj *unstructured.Unstructured, want map[string]string) {
	t.Helper()
	got := obj.GetManagedFields()
	if len(got) != len(want) {
		t.Fatalf("got %d entries, want %d: %v", len(got), len(want), obj.Object["metadata"])
	}
	seen := map[string]bool{}
	for _, entry := range got {
		k := string(entry.Operation) + "/" + entry.Manager
		if entry.APIVersion != "lab.example/v1" || entry.FieldsType != "FieldsV1" || entry.FieldsV1 == nil || entry.Subresource != "" || seen[k] || want[k] == "" {
			t.Fatalf("unexpected entry: %+v", entry)
		}
		seen[k] = true
		var actual, expected map[string]any
		if err := json.Unmarshal(entry.FieldsV1.Raw, &actual); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal([]byte(want[k]), &expected); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(actual, expected) {
			t.Fatalf("%s got %s want %s", k, entry.FieldsV1.Raw, want[k])
		}
	}
}

func checkManagedReads(t *testing.T, c client.WithWatch, expected map[string]string) {
	t.Helper()
	current := applyWidget()
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(current), current); err != nil {
		t.Fatal(err)
	}
	expectOwnership(t, current, expected)
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(applyGVK.GroupVersion().WithKind("WidgetList"))
	if err := c.List(t.Context(), list, client.InNamespace("dev")); err != nil {
		t.Fatal(err)
	}
	if len(list.Items) != 1 {
		t.Fatalf("expected one object, got %d", len(list.Items))
	}
	expectOwnership(t, &list.Items[0], expected)
}

func TestFakeManagedFields(t *testing.T) {
	const first = `{"metadata":{"labels":{"example.org/key":"red"},"annotations":{"a/b~c":"v"}},"spec":{"nested":{"a/b~c":"same","items":[1,2],"empty":{},"unique":123}}}`
	const second = `{"spec":{"nested":{"a/b~c":"same","items":[1,2]}}}`
	const third = `{"spec":{"nested":{"a/b~c":"other","items":[1,3]}}}`
	const all = `{"f:metadata":{"f:annotations":{".":{},"f:a/b~c":{}},"f:labels":{".":{},"f:example.org/key":{}}},"f:spec":{".":{},"f:nested":{".":{},"f:a/b~c":{},"f:empty":{},"f:items":{},"f:unique":{}}}}`
	const shared = `{"f:spec":{".":{},"f:nested":{".":{},"f:a/b~c":{},"f:items":{}}}}`
	const retained = `{"f:metadata":{"f:annotations":{".":{},"f:a/b~c":{}},"f:labels":{".":{},"f:example.org/key":{}}},"f:spec":{".":{},"f:nested":{".":{},"f:empty":{},"f:unique":{}}}}`
	t.Run("default-hidden", func(t *testing.T) {
		c := managedClient(t, false, false)
		expectOwnership(t, managedPatch(t, c, "alpha", first, false, false, false), nil)
		checkManagedReads(t, c, nil)
	})
	t.Run("shared-force-omit-and-ordinary-edit", func(t *testing.T) {
		c := managedClient(t, true, false)
		own := map[string]string{"Apply/alpha": all}
		expectOwnership(t, managedPatch(t, c, "alpha", first, false, false, false), own)
		checkManagedReads(t, c, own)
		own["Apply/beta"] = shared
		expectOwnership(t, managedPatch(t, c, "beta", second, false, false, false), own)
		checkManagedReads(t, c, own)
		if err := patchApply(t, c, "beta", third, false, false, false); !apierrors.IsConflict(err) {
			t.Fatalf("expected conflict: %v", err)
		}
		// The pinned Go fake short-circuits dry runs. It returns no preview
		// while the native fake computes the proposed field set separately.
		expectOwnership(t, managedPatch(t, c, "beta", third, false, true, true), nil)
		checkManagedReads(t, c, own)
		own["Apply/alpha"] = retained
		expectOwnership(t, managedPatch(t, c, "beta", third, false, true, false), own)
		checkManagedReads(t, c, own)
		delete(own, "Apply/alpha")
		expectOwnership(t, managedPatch(t, c, "alpha", `{}`, false, false, false), own)
		obj := applyWidget()
		if err := c.Patch(t.Context(), obj, client.RawPatch(types.MergePatchType, []byte(`{"spec":{"nested":{"items":[2,3]}}}`)), client.FieldOwner("editor")); err != nil {
			t.Fatal(err)
		}
		own["Update/editor"] = `{"f:spec":{"f:nested":{"f:items":{}}}}`
		own["Apply/beta"] = `{"f:spec":{".":{},"f:nested":{".":{},"f:a/b~c":{}}}}`
		expectOwnership(t, obj, own)
		checkManagedReads(t, c, own)
	})
	t.Run("status-fake-limitation", func(t *testing.T) {
		c := managedClient(t, true, true)
		managedPatch(t, c, "author", `{"spec":{"name":"original"}}`, false, false, false)
		got := managedPatch(t, c, "observer", `{"status":{"phase":"ok"}}`, true, false, false)
		// The fake applies a reconstructed whole object. It omits the
		// subresource field and grants the status writer the spec as well.
		// Native status tracking follows the isolated Kubernetes endpoint.
		expected := map[string]string{
			"Apply/author":   `{"f:spec":{".":{},"f:name":{}},"f:status":{}}`,
			"Apply/observer": `{"f:spec":{".":{},"f:name":{}},"f:status":{".":{},"f:phase":{}}}`,
		}
		expectOwnership(t, got, expected)
		checkManagedReads(t, c, expected)
	})
	t.Run("named-create-and-update", func(t *testing.T) {
		c := managedClient(t, true, false)
		obj := applyWidget()
		obj.Object["spec"] = map[string]any{"count": "a", "items": []any{"original"}}
		if err := c.Create(t.Context(), obj, client.FieldOwner("writer")); err != nil {
			t.Fatal(err)
		}
		own := map[string]string{"Update/writer": `{"f:spec":{".":{},"f:count":{},"f:items":{}}}`}
		expectOwnership(t, obj, own)
		obj.Object["spec"].(map[string]any)["count"] = "b"
		if err := c.Update(t.Context(), obj, client.FieldOwner("editor")); err != nil {
			t.Fatal(err)
		}
		own["Update/writer"] = `{"f:spec":{".":{},"f:items":{}}}`
		own["Update/editor"] = `{"f:spec":{"f:count":{}}}`
		expectOwnership(t, obj, own)
		checkManagedReads(t, c, own)
	})
}
