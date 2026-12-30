//go:build offline

package integration

import (
	"encoding/json"
	"reflect"
	"testing"

	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
)

// Verify both halves of each directive against Kubernetes' implementation.
// The current object may have gained unobserved values after the read.
func TestStrategicDirectives(t *testing.T) {
	for _, c := range []struct {
		test                                 string
		typ                                  any
		old, desired, current, patch, merged string
	}{
		{"retain-map", &apps.Deployment{},
			`{"spec":{"strategy":{"type":"RollingUpdate"}}}`,
			`{"spec":{"strategy":{"type":"Recreate"}}}`,
			`{"spec":{"strategy":{"type":"RollingUpdate","rollingUpdate":{"maxSurge":1}}}}`,
			`{"spec":{"strategy":{"$retainKeys":["type"],"type":"Recreate"}}}`,
			`{"spec":{"strategy":{"type":"Recreate"}}}`},
		{"retain-null-and-sort", &apps.Deployment{},
			`{"spec":{"strategy":{"type":"RollingUpdate","rollingUpdate":{"maxSurge":1}}}}`,
			`{"spec":{"strategy":{"type":"Recreate"}}}`,
			`{"spec":{"strategy":{"type":"RollingUpdate","rollingUpdate":{"maxSurge":9}}}}`,
			`{"spec":{"strategy":{"$retainKeys":["type"],"type":"Recreate","rollingUpdate":null}}}`,
			`{"spec":{"strategy":{"type":"Recreate"}}}`},
		{"retain-list-entry", &core.Pod{},
			`{"spec":{"volumes":[{"name":"data","secret":{"secretName":"old"}}]}}`,
			`{"spec":{"volumes":[{"name":"data","configMap":{"name":"settings"}}]}}`,
			`{"spec":{"volumes":[{"name":"data","emptyDir":{}},{"name":"other","emptyDir":{}}]}}`,
			`{"spec":{"$setElementOrder/volumes":[{"name":"data"}],"volumes":[{"$retainKeys":["configMap","name"],"name":"data","configMap":{"name":"settings"},"secret":null}]}}`,
			`{"spec":{"volumes":[{"name":"data","configMap":{"name":"settings"}},{"name":"other","emptyDir":{}}]}}`},
		{"strings-add-delete", &core.Node{},
			`{"spec":{"podCIDRs":["old","keep","gone"]}}`,
			`{"spec":{"podCIDRs":["first","keep","added"]}}`,
			`{"spec":{"podCIDRs":["old","keep","gone","newer"]}}`,
			`{"spec":{"$setElementOrder/podCIDRs":["first","keep","added"],"$deleteFromPrimitiveList/podCIDRs":["gone","old"],"podCIDRs":["first","added"]}}`,
			`{"spec":{"podCIDRs":["first","keep","added","newer"]}}`},
		{"strings-order-only", &core.Node{},
			`{"spec":{"podCIDRs":["a","b"]}}`, `{"spec":{"podCIDRs":["b","a"]}}`,
			`{"spec":{"podCIDRs":["a","b"]}}`, `{"spec":{"$setElementOrder/podCIDRs":["b","a"]}}`,
			`{"spec":{"podCIDRs":["b","a"]}}`},
		{"strings-empty", &core.Node{},
			`{"spec":{"podCIDRs":["old","gone"]}}`, `{"spec":{"podCIDRs":[]}}`,
			`{"spec":{"podCIDRs":["old","new","gone"]}}`,
			`{"spec":{"$deleteFromPrimitiveList/podCIDRs":["gone","old"]}}`, `{"spec":{"podCIDRs":["new"]}}`},
	} {
		t.Run(c.test, func(t *testing.T) {
			decode := func(data []byte) any {
				var v any
				if err := json.Unmarshal(data, &v); err != nil {
					t.Fatal(err)
				}
				return v
			}
			patch, err := strategicpatch.CreateTwoWayMergePatch([]byte(c.old), []byte(c.desired), c.typ)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(decode(patch), decode([]byte(c.patch))) {
				t.Fatalf("patch %s, expected %s", patch, c.patch)
			}
			merged, err := strategicpatch.StrategicMergePatch([]byte(c.current), patch, c.typ)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(decode(merged), decode([]byte(c.merged))) {
				t.Fatalf("merged %s, expected %s", merged, c.merged)
			}
		})
	}
}
