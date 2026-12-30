//go:build offline

package integration

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"k8s.io/apimachinery/pkg/util/strategicpatch"
)

// The JSON decoder preserves bare integer tokens as int64. A []float64
// schema does not convert them or permit mixing them with float tokens.
type strategicNumbersFixture struct {
	Weights []float64 `json:"weights" patchStrategy:"merge"`
}

func TestStrategicNumbers(t *testing.T) {
	schema := &strategicNumbersFixture{}
	check := func(t *testing.T, what string, got []byte, want string) {
		t.Helper()
		decode := func(data []byte) any {
			t.Helper()
			decoder := json.NewDecoder(bytes.NewReader(data))
			decoder.UseNumber()
			var obj any
			if err := decoder.Decode(&obj); err != nil {
				t.Fatal(err)
			}
			return obj
		}
		if !reflect.DeepEqual(decode(got), decode([]byte(want))) {
			t.Fatalf("%s = %s, expected %s", what, got, want)
		}
	}
	for _, tc := range []struct{ name, before, after, live, patch, merged string }{
		{"add-delete-reorder", `{"weights":[2.5,10.5,-7.5,4.5]}`, `{"weights":[9.5,4.5,1.5]}`, `{"weights":[2.5,10.5,-7.5,4.5,5.5]}`,
			`{"$deleteFromPrimitiveList/weights":[-7.5,10.5,2.5],"$setElementOrder/weights":[9.5,4.5,1.5],"weights":[9.5,1.5]}`,
			`{"weights":[9.5,4.5,1.5,5.5]}`},
		{"reorder", `{"weights":[0.1,0.2,0.3]}`, `{"weights":[0.3,0.1,0.2]}`, `{"weights":[0.1,0.2,0.3]}`,
			`{"$setElementOrder/weights":[0.3,0.1,0.2]}`, `{"weights":[0.3,0.1,0.2]}`},
		{"decimal-aliases", `{"weights":[1.25,2.5]}`, `{"weights":[125e-2,2.5000]}`, `{"weights":[1.25,2.5]}`, `{}`, `{"weights":[1.25,2.5]}`},
		// fmt uses scientific notation below 1e-4 or at 1e6. JSON
		// switches at 1e-6 and 1e21, and omits the exponent padding.
		{"lexical-delete", `{"weights":[0.00001,0.0001,2.5,1000000.5,1e-7,1e-10,0.000001,999999.5]}`, `{"weights":[]}`,
			`{"weights":[0.00001,0.0001,2.5,1000000.5,1e-7,1e-10,0.000001,999999.5,11.25]}`,
			`{"$deleteFromPrimitiveList/weights":[0.0001,1000000.5,0.00001,0.000001,1e-7,1e-10,2.5,999999.5]}`, `{"weights":[11.25]}`},
		{"replace", `{"weights":[2.5]}`, `{"weights":[0.1,1e-7]}`, `{"weights":[2.5]}`,
			`{"weights":[0.1,1e-7],"$deleteFromPrimitiveList/weights":[2.5],"$setElementOrder/weights":[0.1,1e-7]}`, `{"weights":[0.1,1e-7]}`},
		{"add-to-empty", `{"weights":[]}`, `{"weights":[5e-324,1.5e-6]}`, `{"weights":[]}`,
			`{"weights":[5e-324,0.0000015]}`, `{"weights":[5e-324,0.0000015]}`},
		{"integers-stay-exact", `{"weights":[9007199254740992,9007199254740993]}`, `{"weights":[9007199254740993,9223372036854775807]}`,
			`{"weights":[9007199254740992,9007199254740993]}`,
			`{"weights":[9223372036854775807],"$deleteFromPrimitiveList/weights":[9007199254740992],"$setElementOrder/weights":[9007199254740993,9223372036854775807]}`,
			`{"weights":[9007199254740993,9223372036854775807]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			patch, err := strategicpatch.CreateTwoWayMergePatch([]byte(tc.before), []byte(tc.after), schema)
			if err != nil {
				t.Fatal(err)
			}
			check(t, "patch", patch, tc.patch)
			result, err := strategicpatch.StrategicMergePatch([]byte(tc.live), patch, schema)
			if err != nil {
				t.Fatal(err)
			}
			check(t, "result", result, tc.merged)
		})
	}
	t.Run("reject-mixed", func(t *testing.T) {
		for _, after := range []string{`{"weights":[1]}`, `{"weights":[1.5,2]}`, `{"weights":["1.5"]}`, `{"weights":[true]}`, `{"weights":[1e500]}`} {
			if _, err := strategicpatch.CreateTwoWayMergePatch([]byte(`{"weights":[1.5]}`), []byte(after), schema); err == nil {
				t.Fatalf("unexpected success for %s", after)
			}
		}
	})
	t.Run("unsafe-float-boundaries", func(t *testing.T) {
		// Pin the two unsafe upstream behaviors. Blood should reject both
		// rather than manufacture an inapplicable or silently lossy patch.
		before := []byte(`{"weights":[0.1]}`)
		patch, err := strategicpatch.CreateTwoWayMergePatch(before, []byte(`{"weights":[0.10000000000000001]}`), schema)
		if err != nil {
			t.Fatal(err)
		}
		check(t, "rounded-away edit", patch, `{}`)
		patch, err = strategicpatch.CreateTwoWayMergePatch(before, []byte(`{"weights":[0.1,1.0]}`), schema)
		if err != nil {
			t.Fatal(err)
		}
		check(t, "lost float type", patch, `{"weights":[1],"$setElementOrder/weights":[0.1,1]}`)
		if _, err := strategicpatch.StrategicMergePatch(before, patch, schema); err == nil {
			t.Fatal("expected a mixed-type error applying the generated patch")
		}
	})
}
