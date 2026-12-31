//go:build protobuf

package wirecontract

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"os/exec"
	"reflect"
	"sort"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer/protobuf"
)

// The encoder receives a JSON object, including its type metadata. Keeping
// data raw avoids passing int64 fields through a floating-point JSON map.
type encodeInput struct {
	Version string          `json:"version"`
	Kind    string          `json:"kind"`
	Data    json.RawMessage `json:"data"`
}

type encodeCase struct {
	gvk     schema.GroupVersionKind
	variant string
	input   encodeInput
	want    runtime.Object
}

// Decode without supplying a target, GVK hint, or default type. The wire
// envelope must identify the object on its own. Comparing typed objects
// checks pointer presence, nested messages, bytes and exact integer values
// while allowing, for example, different ordering of map entries.
func (c encodeCase) check(t *testing.T, decoder runtime.Decoder, data []byte) {
	t.Helper()
	if !bytes.HasPrefix(data, []byte("k8s\x00")) {
		t.Errorf("%s %s: missing Kubernetes protobuf prefix (%d bytes)", c.gvk, c.variant, len(data))
		return
	}
	out, gvk, err := decoder.Decode(data, nil, nil)
	if err != nil || gvk == nil || *gvk != c.gvk || out == nil || out.GetObjectKind().GroupVersionKind() != c.gvk {
		t.Errorf("%s %s: decoded as %v (%T): %v", c.gvk, c.variant, gvk, out, err)
		return
	}
	if !equality.Semantic.DeepEqual(c.want, out) {
		t.Errorf("%s %s: decoded object differs from typed JSON input", c.gvk, c.variant)
		// Give a bounded first-difference diagnostic for large list fixtures.
		actual, err := json.Marshal(out)
		if err != nil {
			t.Fatal(err)
		}
		wireCase{gvk: c.gvk, variant: c.variant, want: c.input.Data}.check(t, actual)
	}
}

func TestWireEncode(t *testing.T) {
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
	var cases []encodeCase
	for _, gvk := range keys {
		for _, variant := range []string{"zero", "seeded"} {
			v := reflect.New(types[gvk])
			if variant == "seeded" {
				new(wireSeed).fill(v.Elem(), wireSeedDepth)
			}
			obj := v.Interface().(runtime.Object)
			obj.GetObjectKind().SetGroupVersionKind(gvk)
			raw, err := json.Marshal(obj)
			if err != nil {
				t.Fatalf("%s %s: %v", gvk, variant, err)
			}
			// Start at the same JSON boundary for both implementations.
			want, err := scheme.New(gvk)
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(raw, want); err != nil || want.GetObjectKind().GroupVersionKind() != gvk {
				t.Fatalf("%s %s: invalid JSON fixture: %v", gvk, variant, err)
			}
			input := encodeInput{Version: gvk.GroupVersion().String(), Kind: gvk.Kind, Data: raw}
			cases = append(cases, encodeCase{gvk: gvk, variant: variant, input: input, want: want})
		}
	}
	t.Logf("%d kinds, %d JSON-to-protobuf cases", len(keys), len(cases))
	t.Run("upstream", func(t *testing.T) {
		for _, c := range cases {
			data, err := runtime.Encode(serializer, c.want)
			if err != nil {
				t.Fatalf("%s %s: %v", c.gvk, c.variant, err)
			}
			c.check(t, serializer, data)
		}
	})
	t.Run("bloodclient", func(t *testing.T) {
		checkNativeEncoding(t, serializer, cases)
	})
}

func checkNativeEncoding(t *testing.T, decoder runtime.Decoder, cases []encodeCase) {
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
		cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--encode-protobuf")
		cmd.Stdin = bytes.NewReader(append(input, ']'))
		out, err := cmd.Output()
		cancel()
		if err != nil {
			if failure, ok := err.(*exec.ExitError); ok {
				t.Logf("stderr: %.500s", failure.Stderr)
			}
			t.Fatal(err)
		}
		var rows []string
		if err := json.Unmarshal(out, &rows); err != nil || len(rows) != n {
			t.Fatalf("got %d of %d encoded objects: %v", len(rows), n, err)
		}
		for i, row := range rows {
			data, err := base64.StdEncoding.Strict().DecodeString(row)
			if err != nil {
				t.Errorf("%s %s: invalid base64: %v", cases[i].gvk, cases[i].variant, err)
				continue
			}
			cases[i].check(t, decoder, data)
		}
		cases = cases[n:]
	}
}
