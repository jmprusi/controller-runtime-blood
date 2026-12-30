//go:build offline

package integration

import (
	"reflect"
	"testing"

	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/defaulting"
)

// controller-runtime's fake does not run CRD admission. Use the actual
// apiextensions traversal over decoded CRD data as the offline oracle. Only
// declared defaults are modeled here, not full schema admission or pruning.
func TestFakeDefaults(t *testing.T) {
	type fields = map[string]any
	property := func(value any, nullable bool) schema.Structural {
		return schema.Structural{Generic: schema.Generic{Default: schema.JSON{Object: value}, Nullable: nullable}}
	}
	settings := schema.Structural{Properties: map[string]schema.Structural{
		"enabled": property(true, false),
		"a.b/c":   property("default", false),
	}}
	item := settings
	item.Default.Object = fields{}
	nested := settings
	nested.Default.Object = fields{}
	spec := schema.Structural{
		Properties: map[string]schema.Structural{
			"replicas":    property(int64(3), false),
			"description": property("ready", false),
			"optional":    property(false, true),
			"nested":      nested,
			"other":       settings,
			"rows":        {Items: &item},
			"numbers":     {Generic: schema.Generic{Default: schema.JSON{Object: []any{int64(9007199254740993)}}}},
		},
	}
	run := func(raw fields, parent schema.Structural) {
		root := schema.Structural{Properties: map[string]schema.Structural{"spec": parent}}
		defaulting.PruneNonNullableNullsWithoutDefaults(raw, &root)
		defaulting.Default(raw, &root)
	}
	t.Run("no-implicit-parent", func(t *testing.T) {
		input := fields{"metadata": fields{"name": "demo"}, "status": fields{"optional": nil}}
		run(input, spec)
		if _, present := input["spec"]; present {
			t.Fatal("created an undeclared parent")
		}
		parent := spec
		parent.Default.Object = fields{}
		run(input, parent)
		want := fields{
			"metadata": fields{"name": "demo"}, "status": fields{"optional": nil},
			"spec": fields{
				"replicas": int64(3), "description": "ready", "optional": false,
				"nested":  fields{"enabled": true, "a.b/c": "default"},
				"numbers": []any{int64(9007199254740993)},
			},
		}
		if !reflect.DeepEqual(input, want) {
			t.Fatalf("defaulted object: %#v", input)
		}
	})
	t.Run("preserve-explicit-empty-false-zero-and-nullable", func(t *testing.T) {
		specFields := fields{"replicas": int64(0), "description": "", "optional": nil, "nested": fields{"enabled": false}, "numbers": []any{}, "other": fields{"a.b/c": "literal"}}
		run(fields{"spec": specFields}, spec)
		want := fields{"replicas": int64(0), "description": "", "optional": nil, "nested": fields{"enabled": false, "a.b/c": "default"}, "numbers": []any{}, "other": fields{"a.b/c": "literal", "enabled": true}}
		if !reflect.DeepEqual(specFields, want) {
			t.Fatalf("overwrote a value: %#v", specFields)
		}
	})
	t.Run("nulls-and-array-items", func(t *testing.T) {
		specFields := fields{"replicas": nil, "nested": nil, "unregistered": nil, "rows": []any{nil, fields{"enabled": false}, fields{"a.b/c": "keep", "unknown": int64(7)}}}
		run(fields{"spec": specFields}, spec)
		wantRows := []any{fields{"enabled": true, "a.b/c": "default"}, fields{"enabled": false, "a.b/c": "default"}, fields{"enabled": true, "a.b/c": "keep", "unknown": int64(7)}}
		if !reflect.DeepEqual(specFields["rows"], wantRows) || specFields["replicas"] != int64(3) || !reflect.DeepEqual(specFields["nested"], wantRows[0]) {
			t.Fatalf("missing defaults: %#v", specFields)
		}
		if v, present := specFields["unregistered"]; !present || v != nil {
			t.Fatal("undeclared null lost")
		}
	})
	t.Run("deep-copies-and-merged-values", func(t *testing.T) {
		before := fields{}
		run(fields{"spec": before}, spec)
		before["numbers"].([]any)[0] = int64(4)
		before["nested"].(fields)["enabled"] = false
		delete(before, "replicas")
		run(fields{"spec": before}, spec)
		if before["replicas"] != int64(3) || before["nested"].(fields)["enabled"] != false || before["numbers"].([]any)[0] != int64(4) {
			t.Fatalf("bad repeated defaults: %#v", before)
		}
		other := fields{}
		run(fields{"spec": other}, spec)
		if other["nested"].(fields)["enabled"] != true || other["numbers"].([]any)[0] != int64(9007199254740993) {
			t.Fatal("shared default state between objects")
		}
	})
}
