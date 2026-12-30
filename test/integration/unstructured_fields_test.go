//go:build offline

package integration

import (
	"reflect"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestUnstructuredFields(t *testing.T) {
	fixture := func() map[string]any {
		return map[string]any{
			"metadata": map[string]any{"labels": map[string]any{"app.kubernetes.io/name": "controller"}},
			"spec": map[string]any{"id": int64(9007199254740993), "ratio": float64(1), "active": false, "empty": "", "absent": nil,
				"array": []any{map[string]any{"name": "first"}}},
		}
	}
	t.Run("typed-leaves-literal-keys-and-no-coercion", func(t *testing.T) {
		o := fixture()
		if name, ok, err := unstructured.NestedString(o, "metadata", "labels", "app.kubernetes.io/name"); err != nil || !ok || name != "controller" {
			t.Fatal(name, ok, err)
		}
		if name, ok, err := unstructured.NestedString(o, "spec", "empty"); err != nil || !ok || name != "" {
			t.Fatal(name, ok, err)
		}
		if active, ok, err := unstructured.NestedBool(o, "spec", "active"); err != nil || !ok || active {
			t.Fatal(active, ok, err)
		}
		if id, ok, err := unstructured.NestedInt64(o, "spec", "id"); err != nil || !ok || id != 9007199254740993 {
			t.Fatal(id, ok, err)
		}
		for _, field := range []string{"ratio", "empty", "active", "absent", "array"} {
			if _, ok, err := unstructured.NestedInt64(o, "spec", field); err == nil || ok {
				t.Fatalf("converted %s to int64", field)
			}
		}
		if _, ok, err := unstructured.NestedBool(o, "spec", "id"); err == nil || ok {
			t.Fatal("converted int64 to bool")
		}
		if _, ok, err := unstructured.NestedString(o, "spec", "active"); err == nil || ok {
			t.Fatal("converted bool to string")
		}
	})
	t.Run("null-missing-and-invalid-paths", func(t *testing.T) {
		o := fixture()
		if raw, ok, err := unstructured.NestedFieldCopy(o, "spec", "absent"); err != nil || !ok || raw != nil {
			t.Fatal(raw, ok, err)
		}
		if _, ok, err := unstructured.NestedString(o, "spec", "absent"); err == nil || ok {
			t.Fatal("accepted explicit null as string")
		}
		for _, parent := range []string{"absent", "missing"} {
			if _, ok, err := unstructured.NestedString(o, "spec", parent, "child"); err != nil || ok {
				t.Fatal(parent, ok, err)
			}
		}
		for _, parent := range []string{"array", "active", "id", "empty"} {
			if _, ok, err := unstructured.NestedFieldCopy(o, "spec", parent, "0"); err == nil || ok {
				t.Fatal(parent, ok, err)
			}
		}
	})
	t.Run("copy-isolation", func(t *testing.T) {
		o := fixture()
		input := map[string]any{"nested": []any{"original"}}
		if err := unstructured.SetNestedField(o, input, "spec", "new"); err != nil {
			t.Fatal(err)
		}
		input["nested"].([]any)[0] = "source"
		copy, ok, err := unstructured.NestedFieldCopy(o, "spec", "new")
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
		copy.(map[string]any)["nested"].([]any)[0] = "detached"
		current, ok, err := unstructured.NestedFieldCopy(o, "spec", "new", "nested")
		if err != nil || !ok || !reflect.DeepEqual(current, []any{"original"}) {
			t.Fatal(current, ok, err)
		}
	})
	t.Run("safe-parent-creation-replacement-and-remove", func(t *testing.T) {
		o := fixture()
		path := []string{"metadata", "annotations", "domain.example/a.b"}
		if err := unstructured.SetNestedField(o, "v", path...); err != nil {
			t.Fatal(err)
		}
		if value, ok, err := unstructured.NestedString(o, path...); err != nil || !ok || value != "v" {
			t.Fatal(value, ok, err)
		}
		if err := unstructured.SetNestedField(o, nil, path...); err != nil {
			t.Fatal(err)
		}
		if value, ok, err := unstructured.NestedFieldCopy(o, path...); err != nil || !ok || value != nil {
			t.Fatal(value, ok, err)
		}
		unstructured.RemoveNestedField(o, path...)
		unstructured.RemoveNestedField(o, path...)
		if value, ok, err := unstructured.NestedFieldCopy(o, "metadata", "annotations"); err != nil || !ok || !reflect.DeepEqual(value, map[string]any{}) {
			t.Fatal(value, ok, err)
		}
		if id, ok, err := unstructured.NestedInt64(o, "spec", "id"); err != nil || !ok || id != 9007199254740993 {
			t.Fatal("lost unrelated numeric field")
		}
	})
	t.Run("invalid-parent-never-mutates", func(t *testing.T) {
		o := fixture()
		before := runtime.DeepCopyJSON(o)
		for _, parent := range []string{"absent", "array", "active", "id", "empty"} {
			if err := unstructured.SetNestedField(o, "x", "spec", parent, "0"); err == nil {
				t.Fatal("overwrote", parent)
			}
			// RemoveNestedField cannot report invalid traversal in Go. Blood
			// also preserves the value and signals a non-map traversal error.
			unstructured.RemoveNestedField(o, "spec", parent, "0")
			if !reflect.DeepEqual(before, o) {
				t.Fatalf("mutated %s", parent)
			}
		}
	})
}
