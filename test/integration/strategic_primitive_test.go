//go:build offline

package integration

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"k8s.io/apimachinery/pkg/util/strategicpatch"
)

// The patch library, not a CRD, supplies the schema here. A tagged type
// exercises both scalar strategies directly without implying that Kubernetes
// accepts strategic patch on arbitrary custom resources.
type strategicPrimitiveFixture struct {
	IDs    []int64 `json:"ids" patchStrategy:"merge"`
	Flags  []bool  `json:"flags" patchStrategy:"merge"`
	Atomic []int64 `json:"atomic"`
}

func TestStrategicPrimitive(t *testing.T) {
	decode := func(t *testing.T, data []byte) any {
		t.Helper()
		d := json.NewDecoder(bytes.NewReader(data))
		d.UseNumber() // Adjacent integers above 2^53 must remain distinct.
		var out any
		if err := d.Decode(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	for _, c := range []struct{ name, before, after, live, patch, merged string }{
		{"integers-add-delete-and-concurrent-values",
			`{"ids":[2,10,-7,4]}`, `{"ids":[9,4,1]}`, `{"ids":[2,10,-7,4,5]}`,
			`{"$deleteFromPrimitiveList/ids":[-7,10,2],"$setElementOrder/ids":[9,4,1],"ids":[9,1]}`,
			`{"ids":[9,4,1,5]}`},
		{"integers-reorder",
			`{"ids":[1,2,3]}`, `{"ids":[3,1,2]}`, `{"ids":[1,2,3]}`,
			`{"$setElementOrder/ids":[3,1,2]}`, `{"ids":[3,1,2]}`},
		// The pinned implementation sorts its original slice in place
		// before checking order; sorting into lexical order can lose the edit.
		{"upstream-sorted-order-quirk",
			`{"ids":[3,1,2]}`, `{"ids":[1,2,3]}`, `{"ids":[3,1,2]}`,
			`{}`, `{"ids":[3,1,2]}`},
		{"integers-empty",
			`{"ids":[2,10,-1]}`, `{"ids":[]}`, `{"ids":[2,10,3,-1]}`,
			`{"$deleteFromPrimitiveList/ids":[-1,10,2]}`, `{"ids":[3]}`},
		{"integers-first-add",
			`{"ids":[]}`, `{"ids":[7,3]}`, `{"ids":[]}`, `{"ids":[7,3]}`, `{"ids":[7,3]}`},
		{"integers-exact",
			`{"ids":[-9223372036854775808,9007199254740992,9007199254740993]}`,
			`{"ids":[9223372036854775807,9007199254740993]}`,
			`{"ids":[-9223372036854775808,9007199254740992,9007199254740993]}`,
			`{"$deleteFromPrimitiveList/ids":[-9223372036854775808,9007199254740992],"$setElementOrder/ids":[9223372036854775807,9007199254740993],"ids":[9223372036854775807]}`,
			`{"ids":[9223372036854775807,9007199254740993]}`},
		{"boolean-replace",
			`{"flags":[false]}`, `{"flags":[true]}`, `{"flags":[false]}`,
			`{"flags":[true],"$deleteFromPrimitiveList/flags":[false],"$setElementOrder/flags":[true]}`, `{"flags":[true]}`},
		{"boolean-order",
			`{"flags":[false,true]}`, `{"flags":[true,false]}`, `{"flags":[false,true]}`,
			`{"$setElementOrder/flags":[true,false]}`, `{"flags":[true,false]}`},
		{"atomic-replaces",
			`{"atomic":[1,2]}`, `{"atomic":[3,2]}`, `{"atomic":[1,2,4]}`, `{"atomic":[3,2]}`, `{"atomic":[3,2]}`},
		{"whole-field-removal", `{"ids":[3]}`, `{}`, `{"ids":[3,4]}`, `{"ids":null}`, `{}`},
	} {
		t.Run(c.name, func(t *testing.T) {
			schema := &strategicPrimitiveFixture{}
			patch, err := strategicpatch.CreateTwoWayMergePatch([]byte(c.before), []byte(c.after), schema)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(decode(t, patch), decode(t, []byte(c.patch))) {
				t.Fatalf("got patch %s, expected %s", patch, c.patch)
			}
			merged, err := strategicpatch.StrategicMergePatch([]byte(c.live), patch, schema)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(decode(t, merged), decode(t, []byte(c.merged))) {
				t.Fatalf("got merge %s, expected %s", merged, c.merged)
			}
		})
	}
	t.Run("reject-mixed", func(t *testing.T) {
		for _, after := range []string{`{"ids":[true]}`, `{"ids":["1"]}`, `{"ids":[2,false]}`, `{"ids":[[2]]}`} {
			if _, err := strategicpatch.CreateTwoWayMergePatch([]byte(`{"ids":[1]}`), []byte(after), &strategicPrimitiveFixture{}); err == nil {
				t.Fatalf("accepted %s", after)
			}
		}
	})
}
