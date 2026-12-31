//go:build protobuf

package wirecontract

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	ext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer/protobuf"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// Populate wire fields, without running admission or defaulting. Each struct
// level costs one unit of depth. Pointers and collections do not consume depth,
// so a list exercises the fields of its items as well as its own metadata.
type wireSeed struct{ serial int }

const wireSeedDepth = 6

func (s *wireSeed) fill(v reflect.Value, depth int) {
	if depth == 0 {
		return
	}
	s.serial++
	switch p := v.Addr().Interface().(type) {
	case *ext.JSON:
		p.Raw = []byte(`{"opaque":[9007199254740993,null,1.025]}`)
	case *ext.JSONSchemaPropsOrBool:
		p.Allows = true
	case *ext.JSONSchemaPropsOrArray:
		p.Schema = &ext.JSONSchemaProps{Type: "string"}
	case *ext.JSONSchemaPropsOrStringArray:
		p.Property = []string{"a", "b"}
	case *meta.Time:
		*p = meta.NewTime(time.Unix(1700000000, 0).UTC())
	case *meta.MicroTime:
		*p = meta.NewMicroTime(time.Unix(1700000000, 123456000).UTC())
	case *meta.FieldsV1:
		p.SetRawString(`{"f:spec":{"f:selector":{}}}`)
	case *runtime.RawExtension:
		p.Raw = []byte(`{"nested":[true,null,9007199254740993]}`)
	case *resource.Quantity:
		*p = resource.MustParse("125m")
	case *intstr.IntOrString:
		*p = intstr.FromString("35%")
		if s.serial%2 == 0 {
			*p = intstr.FromInt32(71)
		}
	default:
		switch v.Kind() {
		case reflect.Pointer:
			v.Set(reflect.New(v.Type().Elem()))
			s.fill(v.Elem(), depth)
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				f := v.Type().Field(i)
				if f.IsExported() && f.Type != reflect.TypeFor[meta.TypeMeta]() && f.Tag.Get("json") != "-" {
					s.fill(v.Field(i), depth-1)
				}
			}
		case reflect.Bool:
			v.SetBool(true)
		case reflect.String:
			v.SetString(fmt.Sprintf("test-%d-π", s.serial))
		case reflect.Float64:
			v.SetFloat(-0.125)
		case reflect.Int32:
			v.SetInt(-int64(s.serial))
		case reflect.Int64:
			v.SetInt(1<<53 + 2*int64(s.serial) + 1)
		case reflect.Map:
			v.Set(reflect.MakeMap(v.Type()))
			for _, name := range []string{"a", "sample.io/key"} {
				elem := reflect.New(v.Type().Elem()).Elem()
				s.fill(elem, depth)
				v.SetMapIndex(reflect.ValueOf(name).Convert(v.Type().Key()), elem)
			}
		case reflect.Slice:
			if v.Type().Elem().Kind() == reflect.Uint8 {
				v.SetBytes([]byte{0, 255, 17, byte(s.serial)})
				return
			}
			count := 1
			if depth == wireSeedDepth-1 || v.Type().Elem().Kind() == reflect.String {
				count = 2
			}
			v.Set(reflect.MakeSlice(v.Type(), count, count))
			for i := range count {
				s.fill(v.Index(i), depth)
			}
		default:
			panic(fmt.Sprintf("unhandled protobuf field type %v", v.Type()))
		}
	}
}

type wireInput struct {
	Version string `json:"version"`
	Kind    string `json:"kind"`
	Data    []byte `json:"data"`
}

type wireCase struct {
	gvk     schema.GroupVersionKind
	variant string
	input   wireInput
	want    json.RawMessage
}

func (c wireCase) check(t *testing.T, got json.RawMessage) {
	t.Helper()
	parse := func(raw json.RawMessage) map[string]any {
		var obj map[string]any
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		if err := d.Decode(&obj); err != nil || obj == nil {
			t.Fatalf("%s %s: expected decoded JSON object, got %.120s (%v)", c.gvk, c.variant, raw, err)
		}
		if items, present := obj["items"]; present && items == nil && strings.HasSuffix(c.gvk.Kind, "List") {
			obj["items"] = []any{}
		}
		return obj
	}
	expected, actual := parse(c.want), parse(got)
	if !reflect.DeepEqual(expected, actual) {
		// Canonicalize only for diagnostics, showing a short window around
		// the first unequal byte even for deeply nested list items.
		a, _ := json.Marshal(expected)
		b, _ := json.Marshal(actual)
		i := 0
		for i < min(len(a), len(b)) && a[i] == b[i] {
			i++
		}
		start := max(0, i-64)
		t.Errorf("%s %s at byte %d: want %.180s, got %.180s", c.gvk, c.variant, i, a[start:], b[start:])
	}
}

func TestWireRoundTrip(t *testing.T) {
	types := rootTypes()
	if len(types) != wireKinds {
		t.Fatalf("pinned Kubernetes wire registry has %d kinds, want %d", len(types), wireKinds)
	}
	scheme := runtime.NewScheme()
	var keys []schema.GroupVersionKind
	for gvk, typ := range types {
		scheme.AddKnownTypeWithName(gvk, reflect.New(typ).Interface().(runtime.Object))
		keys = append(keys, gvk)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
	serializer := protobuf.NewSerializer(scheme, scheme)
	var cases []wireCase
	for _, gvk := range keys {
		for _, variant := range []string{"zero", "seeded"} {
			v := reflect.New(types[gvk])
			if variant == "seeded" {
				new(wireSeed).fill(v.Elem(), wireSeedDepth)
			}
			obj := v.Interface().(runtime.Object)
			obj.GetObjectKind().SetGroupVersionKind(gvk)
			want, err := json.Marshal(obj)
			if err != nil {
				t.Fatalf("%s %s: %v", gvk, variant, err)
			}
			data, err := runtime.Encode(serializer, obj)
			if err != nil || !bytes.HasPrefix(data, []byte("k8s\x00")) {
				t.Fatalf("%s %s: invalid protobuf encoding: %v", gvk, variant, err)
			}
			input := wireInput{gvk.GroupVersion().String(), gvk.Kind, data}
			cases = append(cases, wireCase{gvk, variant, input, want})
		}
	}
	t.Logf("%d kinds, %d wire cases", len(keys), len(cases))
	t.Run("upstream", func(t *testing.T) {
		for _, c := range cases {
			out, gvk, err := serializer.Decode(c.input.Data, nil, nil)
			if err != nil || gvk == nil || *gvk != c.gvk || out == nil || out.GetObjectKind().GroupVersionKind() != c.gvk {
				t.Fatalf("%s %s: decoded as %v: %v", c.gvk, c.variant, gvk, err)
			}
			raw, err := json.Marshal(out)
			if err != nil {
				t.Fatal(err)
			}
			c.check(t, raw)
		}
	})
	t.Run("bloodclient", func(t *testing.T) {
		checkNativeDecoding(t, cases)
	})
}

func checkNativeDecoding(t *testing.T, cases []wireCase) {
	t.Helper()
	const maxBatch = 4 << 20
	for len(cases) != 0 {
		input := []byte{'['}
		n := 0
		for _, c := range cases {
			row, err := json.Marshal(c.input)
			if err != nil {
				t.Fatal(err)
			}
			if len(input)+len(row)+2 > maxBatch {
				break
			}
			if n > 0 {
				input = append(input, ',')
			}
			input = append(input, row...)
			n++
		}
		if n == 0 {
			t.Fatalf("%s exceeds %d byte batch size", cases[0].gvk, maxBatch)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--decode-protobuf")
		cmd.Stdin = bytes.NewReader(append(input, ']'))
		out, err := cmd.Output()
		cancel()
		if err != nil {
			if failure, ok := err.(*exec.ExitError); ok {
				t.Logf("stderr: %.500s", failure.Stderr)
			}
			t.Fatal(err)
		}
		var rows []json.RawMessage
		if err := json.Unmarshal(out, &rows); err != nil || len(rows) != n {
			t.Fatalf("got %d of %d decoded objects: %v", len(rows), n, err)
		}
		for i, raw := range rows {
			cases[i].check(t, raw)
		}
		cases = cases[n:]
	}
}
