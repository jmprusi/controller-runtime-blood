// Package wirecontract pins the optional native protobuf schema to the
// external types registered in the same client-go version as the Go oracle.
package wirecontract

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	ext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/scheme"
	registration "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"
)

const wireKinds = 320 + 2 + 2 // client-go + APIService + CustomResourceDefinition

type registry struct {
	t     *testing.T
	ids   map[reflect.Type]int
	rows  []string
	types []reflect.Type
}

func (r *registry) field(t reflect.Type) string {
	if t.Kind() == reflect.Pointer {
		return r.field(t.Elem())
	}
	// These extension types marshal as unions instead of JSON objects
	// with the names of their wire fields. Carry the recursively registered
	// schema ID in the descriptor, independent of numbering elsewhere.
	switch t {
	case reflect.TypeFor[ext.JSON]():
		return "y"
	case reflect.TypeFor[ext.JSONSchemaPropsOrArray]():
		return "A" + r.field(reflect.TypeFor[ext.JSONSchemaProps]())
	case reflect.TypeFor[ext.JSONSchemaPropsOrBool]():
		return "B" + r.field(reflect.TypeFor[ext.JSONSchemaProps]())
	case reflect.TypeFor[ext.JSONSchemaPropsOrStringArray]():
		return "S" + r.field(reflect.TypeFor[ext.JSONSchemaProps]())
	}
	switch t.PkgPath() + "." + t.Name() {
	case "k8s.io/apimachinery/pkg/apis/meta/v1.Time":
		return "t"
	case "k8s.io/apimachinery/pkg/apis/meta/v1.MicroTime":
		return "u"
	case "k8s.io/apimachinery/pkg/apis/meta/v1.FieldsV1":
		return "f"
	case "k8s.io/apimachinery/pkg/runtime.RawExtension":
		return "r"
	case "k8s.io/apimachinery/pkg/api/resource.Quantity":
		return "q"
	case "k8s.io/apimachinery/pkg/util/intstr.IntOrString":
		return "x"
	}
	switch t.Kind() {
	case reflect.String:
		return "s"
	case reflect.Bool:
		return "b"
	case reflect.Float64:
		// CRD numeric constraints use fixed64 in generated.pb.go, even though
		// their Go struct tags say bytes.
		return "h"
	case reflect.Int32:
		return "i"
	case reflect.Int64:
		return "j"
	case reflect.Map:
		if t.Key().Kind() != reflect.String {
			r.t.Fatal("map key", t)
		}
		return "+" + r.field(t.Elem())
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return "d"
		}
		if t.Name() != "" && t != reflect.TypeFor[ext.ValidationRules]() {
			if t.Elem().Kind() != reflect.String {
				r.t.Fatal("slice", t)
			}
			return "a"
		}
		return "*" + r.field(t.Elem())
	case reflect.Struct:
		if id, ok := r.ids[t]; ok {
			return strconv.Itoa(id)
		}
		if reflect.PointerTo(t).Implements(reflect.TypeFor[json.Marshaler]()) {
			r.t.Log("custom JSON:", t.PkgPath(), t.Name())
		}
		id := len(r.rows) + 1
		r.ids[t] = id
		r.rows = append(r.rows, "")
		r.types = append(r.types, t)
		var row []string
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if !f.IsExported() || f.Type == reflect.TypeFor[meta.TypeMeta]() {
				continue
			}
			j := strings.Split(f.Tag.Get("json"), ",")
			if j[0] == "-" {
				continue
			}
			p := strings.Split(f.Tag.Get("protobuf"), ",")
			if len(p) < 2 || p[1] == "" {
				r.t.Errorf("missing wire number %v.%s", t, f.Name)
				continue
			}
			n, err := strconv.Atoi(p[1])
			if err != nil || n < 1 {
				r.t.Fatal("invalid field number", t, f.Name)
			}
			name := j[0]
			if name == "" && !f.Anonymous {
				name = f.Name
			}
			if strings.ContainsAny(name, " :|?\\\"") {
				r.t.Fatal(name)
			}
			value := r.field(f.Type)
			// encoding/json keeps value structs for omitempty. Time is
			// null when empty, unless the tag also requests omitzero.
			omitEmpty := strings.Contains(f.Tag.Get("json"), ",omitempty") && f.Type.Kind() != reflect.Struct
			omitZero := strings.Contains(f.Tag.Get("json"), ",omitzero")
			if f.Type.Kind() != reflect.Pointer && (omitEmpty || omitZero) {
				value += "?"
			} else if (f.Type.Kind() == reflect.Pointer || f.Type.Kind() == reflect.Slice || f.Type.Kind() == reflect.Map) && !omitEmpty && !omitZero {
				value += "!"
			}
			row = append(row, fmt.Sprintf("%d:%s:%s", n, name, value))
		}
		r.rows[id-1] = strings.Join(row, " ")
		return strconv.Itoa(id)
	default:
		r.t.Fatalf("unsupported type %v", t)
	}
	panic("unreachable")
}

func rootTypes() map[schema.GroupVersionKind]reflect.Type {
	out := make(map[schema.GroupVersionKind]reflect.Type)
	types := scheme.Scheme.AllKnownTypes()
	for _, obj := range []any{meta.Status{}, meta.PartialObjectMetadata{}, meta.PartialObjectMetadataList{}} {
		typ := reflect.TypeOf(obj)
		gvk := schema.GroupVersionKind{Version: "v1", Kind: typ.Name()}
		if typ.Name() != "Status" {
			gvk.Group = "meta.k8s.io"
		}
		types[gvk] = typ
	}
	for gvk, typ := range types {
		ptr := reflect.PointerTo(typ)
		if gvk.Version == "__internal" || !ptr.Implements(reflect.TypeFor[interface{ Marshal() ([]byte, error) }]()) {
			continue
		}
		if (strings.HasPrefix(typ.PkgPath(), "k8s.io/api/") && (ptr.Implements(reflect.TypeFor[meta.Object]()) || ptr.Implements(reflect.TypeFor[meta.ListInterface]()))) ||
			(gvk.Kind == "Status" && gvk.Group == "" && gvk.Version == "v1") ||
			(gvk.Group == "meta.k8s.io" && strings.HasPrefix(gvk.Kind, "PartialObjectMetadata")) {
			out[gvk] = typ
		}
	}
	// These built-ins use their own generated schemes. Do not register
	// any custom instances described by a CRD.
	out[registration.SchemeGroupVersion.WithKind("APIService")] = reflect.TypeFor[registration.APIService]()
	out[registration.SchemeGroupVersion.WithKind("APIServiceList")] = reflect.TypeFor[registration.APIServiceList]()
	out[ext.SchemeGroupVersion.WithKind("CustomResourceDefinition")] = reflect.TypeFor[ext.CustomResourceDefinition]()
	out[ext.SchemeGroupVersion.WithKind("CustomResourceDefinitionList")] = reflect.TypeFor[ext.CustomResourceDefinitionList]()
	return out
}

func schemaOrder(gvk schema.GroupVersionKind) int {
	// Keep the original client's message IDs stable.
	switch gvk.GroupVersion() {
	case registration.SchemeGroupVersion:
		return 1
	case ext.SchemeGroupVersion:
		return 2
	default:
		return 0
	}
}

func TestSchema(t *testing.T) {
	types := rootTypes()
	var keys []schema.GroupVersionKind
	for gvk := range types {
		keys = append(keys, gvk)
	}
	sort.Slice(keys, func(i, j int) bool {
		if a, b := schemaOrder(keys[i]), schemaOrder(keys[j]); a != b {
			return a < b
		}
		return keys[i].String() < keys[j].String()
	})
	var b bytes.Buffer
	fmt.Fprintln(&b, "// Generated from the external Kubernetes types pinned in test/go.mod.")
	fmt.Fprintln(&b, "// See test/wirecontract/schema_test.go. Do not edit by hand.")
	fmt.Fprintln(&b, "namespace controller_runtime.protobuf")
	fmt.Fprintln(&b, "\npriv fn root_id(version: str, kind: str) -> u64 {")
	r := registry{t: t, ids: map[reflect.Type]int{}}
	group := ""
	for _, gvk := range keys {
		version := gvk.GroupVersion().String()
		if group != version {
			if group != "" {
				fmt.Fprintln(&b, "            _ => 0,\n        }\n    }")
			}
			fmt.Fprintf(&b, "    if version == %q {\n        return match kind {\n", version)
			group = version
		}
		fmt.Fprintf(&b, "            %q => %s,\n", gvk.Kind, r.field(types[gvk]))
	}
	fmt.Fprintln(&b, "            _ => 0,\n        }\n    }\n    0\n}")
	fmt.Fprintln(&b, "\npriv fn descriptor(id: u64) -> str from {} {\n    match id {")
	for i, row := range r.rows {
		if strings.Contains(row, "$") {
			fmt.Fprintf(&b, "        %d => r#\"%s\"#, // %s\n", i+1, row, r.types[i])
		} else {
			fmt.Fprintf(&b, "        %d => %q, // %s\n", i+1, row, r.types[i])
		}
	}
	fmt.Fprintln(&b, "        _ => \"\",\n    }\n}")
	t.Logf("%d kinds, %d distinct messages, %d bytes", len(keys), len(r.rows), b.Len())
	if t.Failed() {
		return
	}
	const path = "../../pkg/protobuf/schema.blood"
	if os.Getenv("UPDATE_WIRE_SCHEMA") == "1" {
		if err := os.WriteFile(path, b.Bytes(), 0644); err != nil {
			t.Fatal(err)
		}
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, b.Bytes()) {
		t.Fatal("the native schema no longer matches pinned Kubernetes types")
	}
}
