//go:build offline

package integration

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/managedfields"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

var applyGVK = schema.GroupVersionKind{Group: "lab.example", Version: "v1", Kind: "Widget"}

func applyWidget() *unstructured.Unstructured {
	o := &unstructured.Unstructured{}
	o.SetGroupVersionKind(applyGVK)
	o.SetName("sample")
	o.SetNamespace("dev")
	return o
}

func applyStore(t *testing.T, status bool) (client.WithWatch, watch.Interface) {
	t.Helper()
	s := runtime.NewScheme()
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(applyGVK.GroupVersion().WithKind("WidgetList"))
	s.AddKnownTypeWithName(applyGVK, applyWidget())
	s.AddKnownTypeWithName(list.GroupVersionKind(), list)
	builder := fake.NewClientBuilder().WithScheme(s).WithTypeConverters(managedfields.NewDeducedTypeConverter())
	if status {
		builder.WithStatusSubresource(applyWidget())
	}
	c := builder.Build()
	w, err := c.Watch(t.Context(), list, client.InNamespace("dev"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)
	return c, w
}

// Exercise the wire-equivalent PATCH with application/apply-patch+yaml
// (JSON document) and explicit patch options. The API under test is the
// unstructured, schema-free path, not generated apply configurations.
func patchApply(t *testing.T, c client.WithWatch, owner, body string, status, force, dry bool) error {
	t.Helper()
	obj := applyWidget()
	if err := json.Unmarshal([]byte(body), &obj.Object); err != nil {
		t.Fatal(err)
	}
	doc, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	opts := client.PatchOptions{FieldManager: owner}
	if force {
		opts.Force = &force
	}
	if dry {
		opts.DryRun = []string{"All"}
	}
	patch := client.RawPatch(types.ApplyPatchType, doc)
	if status {
		return c.Status().Patch(t.Context(), applyWidget(), patch, &client.SubResourcePatchOptions{PatchOptions: opts})
	}
	return c.Patch(t.Context(), applyWidget(), patch, &opts)
}

func appliedEvent(t *testing.T, w watch.Interface, want watch.EventType) {
	t.Helper()
	select {
	case event, open := <-w.ResultChan():
		if !open || event.Type != want {
			t.Fatalf("want %s, got %+v", want, event)
		}
		if o, ok := event.Object.(*unstructured.Unstructured); !ok || o.GetName() != "sample" || o.GetNamespace() != "dev" {
			t.Fatalf("wrong event object %#v", event.Object)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("no %s event", want)
	}
}

func appliedState(t *testing.T, c client.WithWatch, expected string) {
	t.Helper()
	obj := applyWidget()
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(obj), obj); err != nil {
		t.Fatal(err)
	}
	var want, got map[string]any
	if err := json.Unmarshal([]byte(expected), &want); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(obj)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"apiVersion", "kind", "metadata"} {
		delete(got, k)
	}
	if got["status"] == nil {
		delete(got, "status")
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}

func TestFakeApply(t *testing.T) {
	must := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Run("maps-sharing-conflict-force-omission-and-deletion", func(t *testing.T) {
		c, w := applyStore(t, false)
		first := `{"spec":{"nested":{"color":"red","a":"one","shared":"same"},"gone":true}}`
		second := `{"spec":{"nested":{"b":"two","shared":"same"}}}`
		must(t, patchApply(t, c, "alpha", first, false, false, false))
		appliedEvent(t, w, watch.Added)
		must(t, patchApply(t, c, "beta", second, false, false, false))
		appliedEvent(t, w, watch.Modified)
		appliedState(t, c, `{"spec":{"nested":{"a":"one","b":"two","color":"red","shared":"same"},"gone":true}}`)
		conflict := `{"spec":{"nested":{"color":"blue","shared":"changed","b":"partial"}}}`
		if err := patchApply(t, c, "beta", conflict, false, false, false); !apierrors.IsConflict(err) {
			t.Fatalf("expected 409, got %v", err)
		}
		quietWatch(t, w)
		appliedState(t, c, `{"spec":{"nested":{"a":"one","b":"two","color":"red","shared":"same"},"gone":true}}`)
		must(t, patchApply(t, c, "alpha", `{"spec":{"nested":{"color":"red"}}}`, false, false, false))
		appliedEvent(t, w, watch.Modified)
		appliedState(t, c, `{"spec":{"nested":{"b":"two","color":"red","shared":"same"}}}`)
		must(t, patchApply(t, c, "beta", conflict, false, true, false))
		appliedEvent(t, w, watch.Modified)
		appliedState(t, c, conflict)
		if err := patchApply(t, c, "alpha", first, false, false, false); !apierrors.IsConflict(err) {
			t.Fatalf("ownership did not transfer: %v", err)
		}
		quietWatch(t, w)
		must(t, c.Delete(t.Context(), applyWidget()))
		appliedEvent(t, w, watch.Deleted)
		must(t, patchApply(t, c, "alpha", first, false, false, false))
		appliedEvent(t, w, watch.Added)
		appliedState(t, c, first)
	})
	t.Run("lists-are-atomic-and-dry-run-never-writes", func(t *testing.T) {
		c, w := applyStore(t, false)
		first := `{"spec":{"items":[{"name":"a","value":"x"},{"name":"b"}]}}`
		second := `{"spec":{"items":[{"name":"a","value":"y"}]}}`
		must(t, patchApply(t, c, "alice", first, false, false, true))
		quietWatch(t, w)
		if err := c.Get(t.Context(), client.ObjectKeyFromObject(applyWidget()), applyWidget()); !apierrors.IsNotFound(err) {
			t.Fatalf("dry run persisted: %v", err)
		}
		must(t, patchApply(t, c, "alice", first, false, false, false))
		appliedEvent(t, w, watch.Added)
		must(t, patchApply(t, c, "bob", second, false, true, true))
		quietWatch(t, w)
		appliedState(t, c, first)
		if err := patchApply(t, c, "bob", second, false, false, false); !apierrors.IsConflict(err) {
			t.Fatalf("dry run changed ownership or list merged: %v", err)
		}
		must(t, patchApply(t, c, "bob", second, false, true, false))
		appliedEvent(t, w, watch.Modified)
		appliedState(t, c, second)
	})
	t.Run("status-isolated-and-conflicts-are-atomic", func(t *testing.T) {
		c, w := applyStore(t, true)
		must(t, patchApply(t, c, "writer", `{"spec":{"message":"hello"},"status":{"state":"ignored"}}`, false, false, false))
		appliedEvent(t, w, watch.Added)
		appliedState(t, c, `{"spec":{"message":"hello"}}`)
		must(t, patchApply(t, c, "observer", `{"status":{"state":"ok"},"spec":{"message":"must-not-write"}}`, true, false, false))
		appliedEvent(t, w, watch.Modified)
		appliedState(t, c, `{"spec":{"message":"hello"},"status":{"state":"ok"}}`)
		if err := patchApply(t, c, "other", `{"status":{"state":"bad"}}`, true, false, false); !apierrors.IsConflict(err) {
			t.Fatalf("status should be owned: %v", err)
		}
		quietWatch(t, w)
		must(t, patchApply(t, c, "other", `{"status":{"state":"bad"}}`, true, true, false))
		appliedEvent(t, w, watch.Modified)
		appliedState(t, c, `{"spec":{"message":"hello"},"status":{"state":"bad"}}`)
		// Record a limitation of this pinned fake only. Its versioned tracker
		// copies the whole live object into a status apply, so status managers
		// unexpectedly claim the unchanged spec too. Do not copy that behavior
		// into a fake with independent status ownership.
		changed := `{"spec":{"message":"world"}}`
		if err := patchApply(t, c, "writer", changed, false, false, false); !apierrors.IsConflict(err) {
			t.Fatalf("recheck the pinned fake's cross-subresource ownership behavior: %v", err)
		}
		quietWatch(t, w)
		must(t, patchApply(t, c, "writer", changed, false, true, false))
		appliedEvent(t, w, watch.Modified)
		appliedState(t, c, `{"spec":{"message":"world"},"status":{"state":"bad"}}`)
	})
	t.Run("equal-leaves-co-owned-until-last-omission", func(t *testing.T) {
		c, w := applyStore(t, false)
		body := `{"spec":{"nested":{"a/b~c":"same","items":[1,2]}}}`
		must(t, patchApply(t, c, "alice", body, false, false, false))
		appliedEvent(t, w, watch.Added)
		must(t, patchApply(t, c, "bob", body, false, false, false))
		appliedEvent(t, w, watch.Modified)
		if err := patchApply(t, c, "alice", `{"spec":{"nested":{"a/b~c":"wrong"}}}`, false, false, false); !apierrors.IsConflict(err) {
			t.Fatalf("expected shared field conflict: %v", err)
		}
		quietWatch(t, w)
		must(t, patchApply(t, c, "bob", `{}`, false, false, false))
		appliedEvent(t, w, watch.Modified)
		appliedState(t, c, body)
		must(t, patchApply(t, c, "alice", `{}`, false, false, false))
		appliedEvent(t, w, watch.Modified)
		appliedState(t, c, `{}`)
	})
	t.Run("ordinary-create-and-stale-revision-are-guarded", func(t *testing.T) {
		c, w := applyStore(t, false)
		obj := applyWidget()
		obj.Object["spec"] = map[string]any{"original": "value"}
		must(t, c.Create(t.Context(), obj))
		appliedEvent(t, w, watch.Added)
		different := `{"spec":{"original":"other"}}`
		if err := patchApply(t, c, "manager", different, false, false, false); !apierrors.IsConflict(err) {
			t.Fatalf("ordinary create should own its fields: %v", err)
		}
		quietWatch(t, w)
		must(t, patchApply(t, c, "manager", different, false, true, false))
		appliedEvent(t, w, watch.Modified)
		stale := `{"apiVersion":"lab.example/v1","kind":"Widget","metadata":{"name":"sample","namespace":"dev","resourceVersion":"999"},"spec":{"original":"bad"}}`
		if err := patchApply(t, c, "manager", stale, false, true, false); !apierrors.IsConflict(err) {
			t.Fatalf("force must not override a stale resourceVersion: %v", err)
		}
		quietWatch(t, w)
		appliedState(t, c, different)
	})
	t.Run("entire-omitted-map-and-missing-manager", func(t *testing.T) {
		c, w := applyStore(t, false)
		body := `{"spec":{"items":[1,2],"nested":{"thing":"a"}}}`
		if err := patchApply(t, c, "", body, false, false, false); !apierrors.IsInvalid(err) {
			t.Fatalf("expected invalid manager: %v", err)
		}
		quietWatch(t, w)
		must(t, patchApply(t, c, "alpha", body, false, false, false))
		appliedEvent(t, w, watch.Added)
		must(t, patchApply(t, c, "alpha", `{}`, false, false, false))
		appliedEvent(t, w, watch.Modified)
		appliedState(t, c, `{}`)
	})
	t.Run("manager-on-ordinary-patch-owns-only-changed-fields", func(t *testing.T) {
		c, w := applyStore(t, false)
		body := `{"spec":{"color":"red","unchanged":"a"}}`
		must(t, patchApply(t, c, "alpha", body, false, false, false))
		appliedEvent(t, w, watch.Added)
		must(t, c.Patch(t.Context(), applyWidget(), client.RawPatch(types.MergePatchType, []byte(`{"spec":{"color":"green"}}`)), client.FieldOwner("alpha")))
		appliedEvent(t, w, watch.Modified)
		if err := patchApply(t, c, "alpha", body, false, false, false); !apierrors.IsConflict(err) {
			t.Fatalf("ordinary patch should own color: %v", err)
		}
		quietWatch(t, w)
		must(t, patchApply(t, c, "alpha", `{"spec":{"unchanged":"b"}}`, false, false, false))
		appliedEvent(t, w, watch.Modified)
		appliedState(t, c, `{"spec":{"color":"green","unchanged":"b"}}`)
	})
}
